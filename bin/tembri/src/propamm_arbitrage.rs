//! Atomic arbitrage in PropAMM fill transactions over a period. Reads the
//! `propamm-report` stages and the `propamm-fill-flows` stage of every day;
//! classifies takers with the current `takers` table.
//!
//! Sample: WETH/stablecoin fills with a horizon-0 Binance markout, a payment
//! row and an ETH/USDT price at the block (as in `propamm-taker-cost`).
//!
//! Rules (see the ADR of the same date):
//! - **AMM leg**: the fill transaction has at least one AMM swap log
//!   (`OTHER_SWAP_TOPICS`).
//! - **Trader**: the transaction's signer and target and the senders of its
//!   PropAMM fills, less PropAMM pools and AMM swap-log emitters. Flows are
//!   netted over the trader, with WETH and native ETH as one asset.
//! - **Own inventory**: the signer sends and receives no ERC-20 token (WETH
//!   included); native ETH to or from the signer is allowed. True by
//!   construction when the signer is a fill sender.
//! - **Net gain after builder payments**: the trader's net flows valued at
//!   the block's ETH/USDT price and $1 per USDC, USDT or DAI, less the
//!   priority fee (direct transfers to the fee recipient are already in the
//!   flows). Not priced when another asset nets to non-zero. A lower bound:
//!   value sent outside the trader set (profit swept to another address of
//!   the operator) is lost to it.
//! - **Opposite directions**: the taker's ETH change on the PropAMM fills and
//!   on the AMM leg (net flows into the swap-log emitters) have opposite
//!   signs.
//! - **Round trip**: opposite directions, PropAMM fills all in one direction,
//!   an AMM leg that swaps only ETH against dollars (no other token nets to
//!   non-zero at the emitters) and a Binance mid. Opposite legs where the AMM
//!   side swaps ETH against another token are routes through WETH.
//! - **Fresh side** (round trips): the leg whose USD-per-ETH price is closer
//!   to the Binance mid at the block (`cex_mid_at_fill`).

use crate::propamm_period::date_range;
use crate::propamm_report::{load_settings, Settings, KLINE_SYMBOLS};
use crate::propamm_taker_cost::quiet;
use crate::{read_cex_series, read_ndjson, write_ndjson};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use tlm_classify::flows::{moves, net_flows, no_loss_some_gain, usd_value, AmmLeg, FlowView};
use tlm_model::{
    TxFlowKind,
    PropammBuilderPayment, PropammCexMarkout, PropammEvent, PropammEventKind, PropammFillTxFlows, PropammTakerLabel, PropammTxEnvelope,
};

/// One priced PropAMM fill.
#[derive(Clone, Debug)]
struct Fill {
    class: String,
    venue: String,
    notional: f64,
    quiet: Option<bool>,
    amm_leg: bool,
    /// PropAMM fills in the transaction, all pairs.
    fills_in_tx: usize,
}

/// Outcome of the trader's net flows after builder payments.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Gain,
    Loss,
    Zero,
    NotPriced,
}

/// Which leg of an opposite-direction transaction is closer to Binance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Fresh {
    Propamm,
    Amm,
    Tie,
}

/// One fill transaction with at least one priced fill.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct ArbTx {
    pub block_number: u64,
    pub tx_hash: String,
    /// Class of the transaction's largest priced fill.
    pub class: String,
    pub propamm_notional_usd: f64,
    pub amm_leg: bool,
    pub own_inventory: bool,
    /// The signer sends native ETH in the transaction (value or internal).
    pub signer_sends_eth: bool,
    /// Trader's net in USD after the priority fee; `None` when not priced.
    pub net_after_builder_usd: Option<f64>,
    /// Same, less the base fee burned.
    pub net_after_all_fees_usd: Option<f64>,
    pub outcome: Outcome,
    /// The earlier token test: ERC-20 transfers only, no token lost and one gained.
    pub token_rule_gain: bool,
    /// Taker's ETH change on the PropAMM fills and on the AMM leg.
    pub propamm_eth: f64,
    pub amm_eth: Option<f64>,
    pub opposite: bool,
    pub round_trip: bool,
    pub fresh: Option<Fresh>,
    pub propamm_price: Option<f64>,
    pub amm_price: Option<f64>,
    pub cex_mid: Option<f64>,
    pub half_spread_usd: f64,
    pub amm_gain_usd: Option<f64>,
    pub builder_payment_usd: f64,
}

/// One AMM pool's share of the AMM legs.
#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct PoolRow {
    pub protocol: String,
    pub emitter: String,
    pub pool_id: Option<String>,
    pub fee_pips: Option<u32>,
    pub txs: usize,
    pub notional_usd: f64,
    /// Notional of the legs that swap only ETH against dollars, for the markout.
    pub marked_notional_usd: f64,
    pub taker_gain_usd: f64,
}

pub(crate) fn propamm_arbitrage_cmd(v: Vec<String>) -> ExitCode {
    let mut settings = match load_settings(&v, "propamm-arbitrage") {
        Ok(settings) => settings,
        Err(code) => return code,
    };
    let value = |name: &str| v.windows(2).find(|window| window[0] == name).map(|window| window[1].clone());
    match (value("--from"), value("--to")) {
        (Some(from), Some(to)) => match date_range(&from, &to) {
            Ok(dates) => settings.dates = dates,
            Err(error) => {
                eprintln!("{error}");
                return ExitCode::from(2);
            }
        },
        (None, None) => {}
        _ => {
            eprintln!("Usage: tembri propamm-arbitrage --config config/propamm_reports.toml [--from YYYY-MM-DD --to YYYY-MM-DD]");
            return ExitCode::from(2);
        }
    }
    match run(&settings) {
        Ok(path) => {
            println!("wrote {}", path.display());
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("PropAMM arbitrage failed: {error}");
            ExitCode::from(1)
        }
    }
}

/// The inputs of one day.
struct Day {
    markouts: Vec<PropammCexMarkout>,
    txs: Vec<PropammTxEnvelope>,
    payments: Vec<PropammBuilderPayment>,
    events: Vec<PropammEvent>,
    flows: Vec<PropammFillTxFlows>,
    eth: tlm_classify::CexSeries,
}

fn load_day(settings: &Settings, date: &str) -> Result<Day, String> {
    let dir = settings.output_dir.join(date);
    let stage = |name: &str| dir.join(format!("{name}.ndjson"));
    for name in ["cex_markouts", "txs", "builder_payments", "events", "fill_tx_flows"] {
        if !stage(name).is_file() {
            return Err(format!("{} is missing; run tembri propamm-report and tembri propamm-fill-flows for {date}", stage(name).display()));
        }
    }
    let [eth_symbol, _] = KLINE_SYMBOLS;
    let day = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(|_| format!("invalid date {date}"))?;
    let paths: Vec<String> = [day.pred_opt(), Some(day), day.succ_opt()]
        .into_iter()
        .flatten()
        .map(|day| settings.binance_dir.join(format!("{eth_symbol}-1s-{day}.csv")))
        .filter(|path| path.is_file())
        .map(|path| path.display().to_string())
        .collect();
    Ok(Day {
        markouts: read_ndjson(&stage("cex_markouts"))?,
        txs: read_ndjson(&stage("txs"))?,
        payments: read_ndjson(&stage("builder_payments"))?,
        events: read_ndjson(&stage("events"))?,
        flows: read_ndjson(&stage("fill_tx_flows"))?,
        eth: read_cex_series(&paths.join(","))?,
    })
}

/// The fills and transactions of one day.
fn day_rows(
    day: &Day,
    labels: &tlm_classify::TakerLabels,
    fills: &mut Vec<Fill>,
    txs_out: &mut Vec<ArbTx>,
    pools: &mut BTreeMap<(String, String, Option<String>), PoolRow>,
) -> Result<(), String> {
    let envelopes: HashMap<&str, &PropammTxEnvelope> = day.txs.iter().map(|tx| (tx.tx_hash.as_str(), tx)).collect();
    let payments: HashMap<&str, &PropammBuilderPayment> = day.payments.iter().map(|row| (row.tx_hash.as_str(), row)).collect();
    let flows: HashMap<&str, &PropammFillTxFlows> = day.flows.iter().map(|row| (row.tx_hash.as_str(), row)).collect();
    let all_pools: HashSet<&str> = day.events.iter().map(|event| event.pool.as_str()).collect();
    let mut fill_events: HashMap<&str, Vec<&PropammEvent>> = HashMap::new();
    for event in day.events.iter().filter(|event| event.kind == PropammEventKind::Fill) {
        fill_events.entry(event.tx_hash.as_str()).or_default().push(event);
    }

    // Priced fills, grouped by transaction in block order.
    let mut by_tx: Vec<(&str, Vec<(&PropammCexMarkout, String)>)> = Vec::new();
    let mut tx_slot: HashMap<&str, usize> = HashMap::new();
    for row in &day.markouts {
        if row.markout_0s_bp.is_none() || row.stable_amount <= 0.0 {
            continue;
        }
        let hash = row.fill_tx_hash.as_str();
        let Some(payment) = payments.get(hash) else { continue };
        if day.eth.price_at(row.block_timestamp).is_none() {
            continue;
        }
        let tx = envelopes.get(hash).ok_or_else(|| format!("{hash} has no transaction envelope"))?;
        let class = labels.classify(&row.sender, &tx.from, tx.to.as_deref()).0;
        let fills_in_tx = fill_events.get(hash).map_or(0, Vec::len);
        fills.push(Fill {
            class: class.clone(),
            venue: row.venue.clone(),
            notional: row.stable_amount,
            quiet: quiet(&day.eth, row.block_timestamp),
            amm_leg: payment.other_swap_logs > 0,
            fills_in_tx,
        });
        let slot = *tx_slot.entry(hash).or_insert_with(|| {
            by_tx.push((hash, Vec::new()));
            by_tx.len() - 1
        });
        by_tx[slot].1.push((row, class));
    }

    for (hash, rows) in by_tx {
        let tx = envelopes[hash];
        let payment = payments[hash];
        let flow = flows.get(hash).ok_or_else(|| format!("{hash} is missing from fill_tx_flows"))?;
        let first = rows[0].0;
        let (eth_usd, _) = day.eth.price_at(first.block_timestamp).ok_or("no ETH price")?;
        let class = rows.iter().max_by(|a, b| a.0.stable_amount.total_cmp(&b.0.stable_amount)).map(|row| row.1.clone()).unwrap_or_default();
        let notional: f64 = rows.iter().map(|(row, _)| row.stable_amount).sum();

        let emitters: HashSet<&str> = flow.swaps.iter().map(|swap| swap.emitter.as_str()).collect();
        let senders: HashSet<&str> =
            fill_events.get(hash).into_iter().flatten().filter_map(|event| event.fill.as_ref().map(|fill| fill.sender.as_str())).collect();
        let mut trader: HashSet<&str> = senders.clone();
        trader.insert(tx.from.as_str());
        if let Some(to) = tx.to.as_deref() {
            trader.insert(to);
        }
        trader.retain(|address| !all_pools.contains(address) && !emitters.contains(address));

        let token_flows: Vec<tlm_model::TxFlow> = flow.flows.iter().filter(|flow| flow.kind != TxFlowKind::Native).cloned().collect();
        let own_inventory = senders.contains(tx.from.as_str()) || !moves(&token_flows, &tx.from);
        let signer_sends_eth = flow.flows.iter().any(|flow| flow.kind == TxFlowKind::Native && flow.from == tx.from);
        let net = net_flows(&flow.flows, &trader, FlowView::EthMerged)?;
        let priority_usd = payment.priority_fee_wei as f64 / 1e18 * eth_usd;
        let burn_usd = payment.gas_used as f64 * flow.base_fee_per_gas as f64 / 1e18 * eth_usd;
        let net_after_builder = if flow.unparsed_transfers > 0 { None } else { usd_value(&net, eth_usd).map(|value| value - priority_usd) };
        let outcome = outcome_of(net_after_builder);
        let token_rule_gain = no_loss_some_gain(&net_flows(&flow.flows, &trader, FlowView::TransfersOnly)?);

        // PropAMM leg, taker side.
        let sign = |row: &PropammCexMarkout| if row.taker_side == "buy_weth" { 1.0 } else { -1.0 };
        let propamm_eth: f64 = rows.iter().map(|(row, _)| sign(row) * row.weth_amount).sum();
        let one_direction = rows.iter().all(|(row, _)| row.taker_side == first.taker_side);
        let weth: f64 = rows.iter().map(|(row, _)| row.weth_amount).sum();
        let propamm_price = (one_direction && weth > 0.0).then(|| notional / weth);
        let half_spread_usd: f64 = rows.iter().map(|(row, _)| -row.markout_0s_bp.unwrap_or(0.0) * row.stable_amount / 1e4).sum();
        let cex_mid = rows.iter().find_map(|(row, _)| row.cex_mid_at_fill);

        let amm_leg = payment.other_swap_logs > 0;
        let (mut amm_eth, mut opposite, mut round_trip, mut fresh, mut amm_price, mut amm_gain) = (None, false, false, None, None, None);
        if amm_leg && !emitters.is_empty() {
            let leg = AmmLeg::from_net(&net_flows(&flow.flows, &emitters, FlowView::EthMerged)?);
            let taker_eth = -leg.eth_in;
            amm_eth = Some(taker_eth);
            opposite = taker_eth != 0.0 && propamm_eth != 0.0 && taker_eth.signum() != propamm_eth.signum();
            amm_price = leg.price();
            amm_gain = cex_mid.and_then(|mid| leg.gain_usd(mid));
            if let (true, Some(prop), Some(amm), Some(mid)) = (opposite, propamm_price, amm_price, cex_mid) {
                round_trip = true;
                let (prop_gap, amm_gap) = ((prop - mid).abs(), (amm - mid).abs());
                fresh = Some(if prop_gap < amm_gap {
                    Fresh::Propamm
                } else if amm_gap < prop_gap {
                    Fresh::Amm
                } else {
                    Fresh::Tie
                });
            }
            pool_rows(flow, cex_mid, pools)?;
        }

        txs_out.push(ArbTx {
            block_number: first.block_number,
            tx_hash: hash.to_string(),
            class,
            propamm_notional_usd: notional,
            amm_leg,
            own_inventory,
            signer_sends_eth,
            net_after_builder_usd: net_after_builder,
            net_after_all_fees_usd: net_after_builder.map(|value| value - burn_usd),
            outcome,
            token_rule_gain,
            propamm_eth,
            amm_eth,
            opposite,
            round_trip,
            fresh,
            propamm_price,
            amm_price,
            cex_mid,
            half_spread_usd,
            amm_gain_usd: amm_gain,
            builder_payment_usd: (payment.priority_fee_wei + payment.direct_transfer_wei) as f64 / 1e18 * eth_usd,
        });
    }
    Ok(())
}

fn outcome_of(net: Option<f64>) -> Outcome {
    match net {
        None => Outcome::NotPriced,
        Some(value) if value > 0.0 => Outcome::Gain,
        Some(value) if value < 0.0 => Outcome::Loss,
        Some(_) => Outcome::Zero,
    }
}

/// Adds one transaction's AMM swaps to the pool table. A singleton (V4 pool
/// manager, Balancer vault) with swaps on several pools in the transaction
/// is one row with pool id `several`.
fn pool_rows(
    flow: &PropammFillTxFlows,
    cex_mid: Option<f64>,
    pools: &mut BTreeMap<(String, String, Option<String>), PoolRow>,
) -> Result<(), String> {
    let mut by_emitter: BTreeMap<&str, Vec<&tlm_model::TxSwapLog>> = BTreeMap::new();
    for swap in &flow.swaps {
        by_emitter.entry(swap.emitter.as_str()).or_default().push(swap);
    }
    for (emitter, swaps) in by_emitter {
        let ids: HashSet<Option<&str>> = swaps.iter().map(|swap| swap.pool_id.as_deref()).collect();
        let pool_id = match ids.len() {
            1 => swaps[0].pool_id.clone(),
            _ => Some("several".to_string()),
        };
        let fee_pips = if ids.len() == 1 { swaps[0].fee_pips } else { None };
        let members: HashSet<&str> = [emitter].into();
        let leg = AmmLeg::from_net(&net_flows(&flow.flows, &members, FlowView::EthMerged)?);
        let notional = if leg.stable_in_usd != 0.0 {
            leg.stable_in_usd.abs()
        } else if let (true, Some(mid)) = (leg.eth_in != 0.0, cex_mid) {
            leg.eth_in.abs() * mid
        } else {
            0.0
        };
        let row = pools.entry((swaps[0].protocol.clone(), emitter.to_string(), pool_id.clone())).or_insert_with(|| PoolRow {
            protocol: swaps[0].protocol.clone(),
            emitter: emitter.to_string(),
            pool_id,
            fee_pips,
            ..PoolRow::default()
        });
        row.txs += 1;
        row.notional_usd += notional;
        if let (Some(_), Some(mid)) = (leg.price(), cex_mid) {
            row.marked_notional_usd += notional;
            row.taker_gain_usd += leg.gain_usd(mid).unwrap_or(0.0);
        }
    }
    Ok(())
}

fn pct(part: f64, whole: f64) -> String {
    // `+ 0.0` turns the -0.0 of an empty f64 sum into 0.0.
    if whole > 0.0 { format!("{:.1}%", part / whole * 1e2 + 0.0) } else { "–".into() }
}

fn money(value: f64) -> String {
    if value.abs() < 1e6 { format!("${:.0}k", value / 1e3 + 0.0) } else { format!("${:.1}M", value / 1e6) }
}

/// Classes ordered by notional, largest first, after "all".
fn class_order<'a>(notional: impl Iterator<Item = (&'a str, f64)>) -> Vec<String> {
    let mut totals: BTreeMap<&str, f64> = BTreeMap::new();
    for (class, value) in notional {
        *totals.entry(class).or_default() += value;
    }
    let mut classes: Vec<(&str, f64)> = totals.into_iter().collect();
    classes.sort_by(|a, b| b.1.total_cmp(&a.1));
    std::iter::once("all".to_string()).chain(classes.into_iter().map(|(class, _)| class.to_string())).collect()
}

/// Sum of notional and count over the fills that pass `keep`.
fn tally<'a>(fills: impl Iterator<Item = &'a Fill>, keep: impl Fn(&Fill) -> bool) -> (usize, f64) {
    fills.filter(|fill| keep(fill)).fold((0, 0.0), |(count, notional), fill| (count + 1, notional + fill.notional))
}

fn split_table(out: &mut String, fills: &[Fill], classes: &[String]) {
    let _ = writeln!(out, "| Class | Fills | Notional | (a) AMM leg | (b) PropAMM only, one fill | (c) PropAMM only, several fills | (b)+(c) |\n|---|---:|---:|---:|---:|---:|---:|");
    for class in classes {
        let group: Vec<&Fill> = fills.iter().filter(|fill| class == "all" || &fill.class == class).collect();
        let (count, notional) = tally(group.iter().copied(), |_| true);
        if count == 0 {
            continue;
        }
        let part = |keep: &dyn Fn(&Fill) -> bool| {
            let (n, value) = tally(group.iter().copied(), keep);
            format!("{} / {} ({})", pct(n as f64, count as f64), pct(value, notional), money(value))
        };
        let _ = writeln!(
            out,
            "| {class} | {count} | {} | {} | {} | {} | {} |",
            money(notional),
            part(&|fill| fill.amm_leg),
            part(&|fill| !fill.amm_leg && fill.fills_in_tx == 1),
            part(&|fill| !fill.amm_leg && fill.fills_in_tx > 1),
            part(&|fill| !fill.amm_leg),
        );
    }
}

fn run(settings: &Settings) -> Result<PathBuf, String> {
    let dates = &settings.dates;
    let (Some(first), Some(last)) = (dates.first(), dates.last()) else {
        return Err("no dates".into());
    };
    let labels_table: Vec<PropammTakerLabel> = read_ndjson(&settings.takers)?;
    let labels = tlm_classify::TakerLabels::new(&labels_table)?;
    let (mut fills, mut txs, mut pools) = (Vec::new(), Vec::new(), BTreeMap::new());
    for date in dates {
        let day = load_day(settings, date)?;
        day_rows(&day, &labels, &mut fills, &mut txs, &mut pools)?;
    }
    let fill_classes = class_order(fills.iter().map(|fill| (fill.class.as_str(), fill.notional)));
    let tx_classes = class_order(txs.iter().map(|tx| (tx.class.as_str(), tx.propamm_notional_usd)));

    let mut out = String::new();
    let _ = writeln!(out, "# Atomic arbitrage in PropAMM fill transactions: {first} to {last}\n");
    let _ = writeln!(
        out,
        "{} days. WETH/USDC and WETH/USDT PropAMM fills with a horizon-0 Binance markout, a builder-payment row and an ETH/USDT price at the block, from the stages in `{}`; taker classes from `{}` ({} labels). Shares are pooled over the period (not means of daily shares); \"fills / notional\" gives the share by count, then by stablecoin notional.\n",
        dates.len(),
        settings.output_dir.display(),
        settings.takers.display(),
        labels_table.len()
    );

    // 1. AMM leg share.
    let _ = writeln!(out, "## 1. Fills in transactions with an AMM leg\n");
    let _ = writeln!(out, "AMM leg: the transaction has a Uniswap V2/V3/V4 Swap, Curve TokenExchange or Balancer V2 Swap log.\n");
    let total = tally(fills.iter(), |_| true);
    let amm = tally(fills.iter(), |fill| fill.amm_leg);
    let _ = writeln!(
        out,
        "All: {} of {} fills ({}), {} of {} ({}).\n",
        amm.0,
        total.0,
        pct(amm.0 as f64, total.0 as f64),
        money(amm.1),
        money(total.1),
        pct(amm.1, total.1)
    );
    for (title, key) in [("By taker class", 0), ("By venue", 1)] {
        let _ = writeln!(out, "{title}:\n\n| {} | Fills | Notional | With AMM leg (fills) | With AMM leg (notional) |\n|---|---:|---:|---:|---:|", if key == 0 { "Class" } else { "Venue" });
        let groups = if key == 0 { fill_classes.clone() } else { class_order(fills.iter().map(|fill| (fill.venue.as_str(), fill.notional))) };
        for group in groups.iter().skip(1) {
            let member = |fill: &Fill| if key == 0 { &fill.class == group } else { &fill.venue == group };
            let all = tally(fills.iter(), member);
            let with = tally(fills.iter(), |fill| member(fill) && fill.amm_leg);
            let _ = writeln!(out, "| {group} | {} | {} | {} | {} |", all.0, money(all.1), pct(with.0 as f64, all.0 as f64), pct(with.1, all.1));
        }
        let _ = writeln!(out);
    }

    // 2. Three-way split.
    let _ = writeln!(out, "## 2. Split of fills by transaction type\n");
    let _ = writeln!(out, "(a) the transaction has an AMM leg; (b) no AMM leg and one PropAMM fill (any pair): the strict single-swap rule of `propamm-taker-cost`; (c) no AMM leg and several PropAMM fills: what the loose rule adds. Each cell: share of fills / share of notional (notional).\n");
    let _ = writeln!(out, "All fills:\n");
    split_table(&mut out, &fills, &fill_classes);
    let quiet_fills: Vec<Fill> = fills.iter().filter(|fill| fill.quiet == Some(true)).cloned().collect();
    let _ = writeln!(out, "\nQuiet fills (ETH/USDT moved less than 1 bp from 5 s before the block to 1 s after); (b)+(c) is the loose-rule sample of `propamm-taker-cost`:\n");
    split_table(&mut out, &quiet_fills, &fill_classes);

    // 3. Token-flow test.
    let _ = writeln!(out, "\n## 3. Token-flow test\n");
    let _ = writeln!(out, "One row per fill transaction with a priced fill; class of its largest fill. Trader: signer, target and fill senders, less PropAMM pools and AMM swap-log emitters. WETH and native ETH count as one asset. **Own inventory**: the signer sends and receives no ERC-20 token, WETH included (true when the signer is a fill sender). **Signer sends ETH**: the signer sends native ETH (value or internal), shown apart. **Gain / loss**: the trader's net flows at the block's ETH/USDT price and $1 per USDC, USDT, DAI, less the priority fee; direct transfers to the builder are in the flows. **Zero**: the trader ends with exactly nothing after the priority fee (typically all profit swept to another address). **Not priced**: another token nets to non-zero. Gain and loss are a lower bound on the trader's result: value it sends to an address outside the trader set counts as lost. **After all fees** also takes off the base fee burned. **Earlier token test**: ERC-20 transfers only, no token lost and at least one gained (no ETH, no payments). Each cell: share of transactions / share of PropAMM notional.\n");
    let _ = writeln!(out, "| Class | Txs | PropAMM notional | Own inventory | Signer sends ETH | Gain after builder payments | Loss after builder payments | Zero | Not priced | Gain after all fees | Earlier token test |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for class in &tx_classes {
        let group: Vec<&ArbTx> = txs.iter().filter(|tx| class == "all" || &tx.class == class).collect();
        if group.is_empty() {
            continue;
        }
        let notional: f64 = group.iter().map(|tx| tx.propamm_notional_usd).sum();
        let share = |keep: &dyn Fn(&ArbTx) -> bool| {
            let kept: Vec<&&ArbTx> = group.iter().filter(|tx| keep(tx)).collect();
            let value: f64 = kept.iter().map(|tx| tx.propamm_notional_usd).sum();
            format!("{} / {}", pct(kept.len() as f64, group.len() as f64), pct(value, notional))
        };
        let _ = writeln!(
            out,
            "| {class} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            group.len(),
            money(notional),
            share(&|tx| tx.own_inventory),
            share(&|tx| tx.signer_sends_eth),
            share(&|tx| tx.outcome == Outcome::Gain),
            share(&|tx| tx.outcome == Outcome::Loss),
            share(&|tx| tx.outcome == Outcome::Zero),
            share(&|tx| tx.outcome == Outcome::NotPriced),
            share(&|tx| tx.net_after_all_fees_usd.is_some_and(|value| value > 0.0)),
            share(&|tx| tx.token_rule_gain),
        );
    }

    // 4. Fresh side.
    let _ = writeln!(out, "\n## 4. Which side is fresh\n");
    let _ = writeln!(out, "Transactions with an AMM leg. **Opposite**: the taker's ETH change on the PropAMM fills and on the AMM leg (net flows into the swap-log emitters, WETH and ETH as one) have opposite signs. **Round trip**: opposite, with the PropAMM fills all in one direction and an AMM leg that swaps only ETH against dollars (no other token nets to non-zero at the emitters); the other opposite transactions are mostly routes through WETH (the AMM leg swaps ETH against another token). **Fresh side** (round trips): the leg whose USD-per-ETH price is closer to the Binance mid at the block; PropAMM price = stablecoin over WETH of the transaction's fills; AMM price = dollars over ETH at the emitters. Dollar stablecoins are taken at $1. Cells: transactions (share of the column before by count / by PropAMM notional).\n");
    let _ = writeln!(out, "| Class | With AMM leg | Opposite | Round trip (of opposite) | PropAMM fresher | AMM fresher | Tie |\n|---|---:|---:|---:|---:|---:|---:|");
    for class in &tx_classes {
        let with: Vec<&ArbTx> = txs.iter().filter(|tx| tx.amm_leg && (class == "all" || &tx.class == class)).collect();
        if with.is_empty() {
            continue;
        }
        let value = |rows: &[&ArbTx]| rows.iter().map(|tx| tx.propamm_notional_usd).sum::<f64>();
        let opposite: Vec<&ArbTx> = with.iter().copied().filter(|tx| tx.opposite).collect();
        let priced: Vec<&ArbTx> = opposite.iter().copied().filter(|tx| tx.round_trip).collect();
        let side = |fresh: Fresh| {
            let rows: Vec<&ArbTx> = priced.iter().copied().filter(|tx| tx.fresh == Some(fresh)).collect();
            format!("{} ({} / {})", rows.len(), pct(rows.len() as f64, priced.len() as f64), pct(value(&rows), value(&priced)))
        };
        let _ = writeln!(
            out,
            "| {class} | {} ({}) | {} ({} / {}) | {} ({} / {}) | {} | {} | {} |",
            with.len(),
            money(value(&with)),
            opposite.len(),
            pct(opposite.len() as f64, with.len() as f64),
            pct(value(&opposite), value(&with)),
            priced.len(),
            pct(priced.len() as f64, opposite.len() as f64),
            pct(value(&priced), value(&opposite)),
            side(Fresh::Propamm),
            side(Fresh::Amm),
            side(Fresh::Tie),
        );
    }
    let _ = writeln!(out, "\nIn the fresh-side columns the shares are of the round trips.");

    // 5. Where the profit comes from.
    let _ = writeln!(out, "\n## 5. Where the profit comes from\n");
    let _ = writeln!(out, "Round trips (section 4). Notional-weighted means over transactions, in bp of PropAMM notional: half-spread paid on the PropAMM fills (negated horizon-0 markout); the taker's gain on the AMM leg valued at the Binance mid; the builder payment (priority fee plus direct transfers). **Sum** = AMM gain − half-spread − payment. **Measured net** = the trader's net after builder payments from section 3, over the same transactions where priced; it is lower than the sum when the trader sends part of the proceeds to an address outside the trader set (another contract of the same operator, or a token payment to a third party). **Agree** = share of priced transactions where the two differ by less than 0.5 bp of PropAMM notional.\n");
    let _ = writeln!(out, "| Class | Txs | PropAMM notional | Half-spread | AMM-leg gain | Builder payment | Sum | Measured net (priced txs) | Agree |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|");
    for class in &tx_classes {
        let rows: Vec<&ArbTx> =
            txs.iter().filter(|tx| tx.round_trip && (class == "all" || &tx.class == class)).collect();
        let notional: f64 = rows.iter().map(|tx| tx.propamm_notional_usd).sum();
        if rows.is_empty() || notional <= 0.0 {
            continue;
        }
        let bp = |value: f64| value / notional * 1e4;
        let half: f64 = rows.iter().map(|tx| tx.half_spread_usd).sum();
        let gain: f64 = rows.iter().filter_map(|tx| tx.amm_gain_usd).sum();
        let paid: f64 = rows.iter().map(|tx| tx.builder_payment_usd).sum();
        let measured: Vec<&&ArbTx> = rows.iter().filter(|tx| tx.net_after_builder_usd.is_some()).collect();
        let measured_notional: f64 = measured.iter().map(|tx| tx.propamm_notional_usd).sum();
        let measured_net: f64 = measured.iter().filter_map(|tx| tx.net_after_builder_usd).sum();
        let agree = measured
            .iter()
            .filter(|tx| {
                let sum = tx.amm_gain_usd.unwrap_or(0.0) - tx.half_spread_usd - tx.builder_payment_usd;
                tx.net_after_builder_usd.is_some_and(|net| (sum - net).abs() / tx.propamm_notional_usd * 1e4 < 0.5)
            })
            .count();
        let _ = writeln!(
            out,
            "| {class} | {} | {} | {:.2} | {:.2} | {:.2} | {:.2} | {} | {} |",
            rows.len(),
            money(notional),
            bp(half),
            bp(gain),
            bp(paid),
            bp(gain - half - paid),
            if measured_notional > 0.0 { format!("{:.2} ({} txs)", measured_net / measured_notional * 1e4, measured.len()) } else { "–".into() },
            pct(agree as f64, measured.len() as f64),
        );
    }

    // 6. AMM pools.
    let _ = writeln!(out, "\n## 6. AMM pools in the AMM legs\n");
    let _ = writeln!(out, "All fill transactions with an AMM leg. Per swap-log emitter (pool, or V4 pool manager / Balancer vault with the pool id; `several` when one transaction swaps on several pools of the singleton). Notional: the dollar side of the emitter's net flows, else its ETH side at the Binance mid. Taker markout: the taker's gain on that emitter valued at the Binance mid, in bp of its notional, over the legs that swap only ETH against dollars (after the pool fee, because the emitter's net flows include the fee the taker paid; positive: LPs, with any protocol fee share, lost that much against the Binance mid net of fee income). Fee: from the V4 log; V2- and V3-style logs carry no fee. Top 20 by notional.\n");
    let mut pool_list: Vec<&PoolRow> = pools.values().collect();
    pool_list.sort_by(|a, b| b.notional_usd.total_cmp(&a.notional_usd));
    let pool_total: f64 = pool_list.iter().map(|row| row.notional_usd).sum();
    let _ = writeln!(out, "| Protocol | Emitter | Pool id | Fee | Txs | Notional | Share | Taker markout (bp) | Marked notional |\n|---|---|---|---:|---:|---:|---:|---:|---:|");
    for row in pool_list.iter().take(20) {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            row.protocol,
            row.emitter,
            row.pool_id.as_deref().map(|id| if id.len() > 14 { format!("{}…", &id[..12]) } else { id.to_string() }).unwrap_or_default(),
            row.fee_pips.map(|fee| format!("{:.2}%", fee as f64 / 1e4)).unwrap_or_default(),
            row.txs,
            money(row.notional_usd),
            pct(row.notional_usd, pool_total),
            if row.marked_notional_usd > 0.0 { format!("{:.2}", row.taker_gain_usd / row.marked_notional_usd * 1e4) } else { "–".into() },
            money(row.marked_notional_usd),
        );
    }
    let marked_total: f64 = pool_list.iter().map(|row| row.marked_notional_usd).sum();
    let gain_total: f64 = pool_list.iter().map(|row| row.taker_gain_usd).sum();
    let _ = writeln!(
        out,
        "| **All marked emitters** | {} emitters |  |  | {} | {} | 100.0% | {} | {} |",
        pool_list.len(),
        pool_list.iter().map(|row| row.txs).sum::<usize>(),
        money(pool_total),
        if marked_total > 0.0 { format!("{:.2}", gain_total / marked_total * 1e4) } else { "–".into() },
        money(marked_total),
    );
    let _ = writeln!(out, "\nThe last row covers every emitter, not only the top 20; its markout is notional-weighted over all marked legs (total taker gain over total marked notional). Txs there counts emitter-transaction pairs.");
    let _ = writeln!(out, "\n{} emitters, {} of AMM-leg notional in total.", pool_list.len(), money(pool_total));

    let dir = &settings.output_dir;
    fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    write_ndjson(&dir.join(format!("arbitrage_txs_{first}_{last}.ndjson")), &txs)?;
    write_ndjson(&dir.join(format!("arbitrage_pools_{first}_{last}.ndjson")), &pool_list)?;
    let path = dir.join(format!("propamm_arbitrage_{first}_{last}.md"));
    fs::write(&path, out).map_err(|e| e.to_string())?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tlm_classify::markout::{USDC, WETH};
    use tlm_model::{PropammFillTerms, TxFlow, TxSwapLog};

    const BASE: u64 = 1_788_998_400;
    const SIGNER: &str = "0x00000000000000000000000000000000000000e0";
    const BOT: &str = "0x00000000000000000000000000000000000000b0";
    const PROPAMM: &str = "0x00000000000000000000000000000000000000a0";
    const AMM: &str = "0x00000000000000000000000000000000000000c0";
    const HASH: &str = "0x01";

    fn transfer(asset: &str, from: &str, to: &str, amount: u128) -> TxFlow {
        TxFlow { kind: TxFlowKind::Transfer, asset: asset.into(), from: from.into(), to: to.into(), amount }
    }

    /// The bot buys 1 WETH for 2,000 USDC on the PropAMM and sells it for
    /// 2,004 USDC on the AMM, with Binance at 2,001 and a 0.001 ETH priority fee.
    fn round_trip_day() -> Day {
        let mut eth = tlm_classify::CexSeries::default();
        let csv: String = (0..20u64).map(|second| format!("{},2001,2001,2001,2001,1,0,0,1\n", (BASE + second) * 1000)).collect();
        eth.add_binance_klines(&csv).unwrap();
        let markout: PropammCexMarkout = serde_json::from_value(serde_json::json!({
            "block_number": 1, "block_timestamp": BASE + 10, "venue": "v", "pool": PROPAMM, "builder": null,
            "fill_tx_hash": HASH, "fill_tx_position": 0, "log_index": 0, "sender": BOT, "recipient": BOT,
            "taker_side": "buy_weth", "stable": "usdc", "weth_amount": 1.0, "stable_amount": 2000.0, "fill_price": 2000.0,
            "cex_mid_at_fill": 2001.0, "cex_age_at_fill_s": 0, "markout_minus_12s_bp": null, "markout_minus_4s_bp": null,
            "markout_minus_2s_bp": null, "markout_0s_bp": 5.0, "markout_12s_bp": null, "markout_60s_bp": null, "markout_300s_bp": null
        }))
        .unwrap();
        let fill = PropammEvent {
            block_number: 1,
            pool: PROPAMM.into(),
            venue: "v".into(),
            builder: None,
            tx_hash: HASH.into(),
            tx_position: 0,
            cumulative_gas_before: 0,
            update_timestamp: None,
            kind: PropammEventKind::Fill,
            fill: Some(PropammFillTerms {
                log_index: 0,
                sender: BOT.into(),
                token_in: USDC.into(),
                token_out: WETH.into(),
                amount_in: 2_000_000_000,
                amount_out: 1_000_000_000_000_000_000,
                recipient: BOT.into(),
            }),
        };
        Day {
            markouts: vec![markout],
            txs: vec![PropammTxEnvelope {
                block_number: 1,
                tx_hash: HASH.into(),
                tx_position: 0,
                from: SIGNER.into(),
                to: Some(BOT.into()),
                max_priority_fee_per_gas: None,
            }],
            payments: vec![PropammBuilderPayment {
                block_number: 1,
                tx_hash: HASH.into(),
                tx_position: 0,
                builder: None,
                fee_recipient: "0xfe".into(),
                gas_used: 100_000,
                effective_priority_fee_per_gas: 0,
                priority_fee_wei: 1_000_000_000_000_000,
                direct_transfer_wei: 0,
                direct_transfers: 0,
                other_swap_logs: 1,
            }],
            events: vec![fill],
            flows: vec![PropammFillTxFlows {
                block_number: 1,
                tx_hash: HASH.into(),
                tx_position: 0,
                base_fee_per_gas: 0,
                flows: vec![
                    transfer(WETH, PROPAMM, BOT, 1_000_000_000_000_000_000),
                    transfer(USDC, BOT, PROPAMM, 2_000_000_000),
                    transfer(WETH, BOT, AMM, 1_000_000_000_000_000_000),
                    transfer(USDC, AMM, BOT, 2_004_000_000),
                ],
                swaps: vec![TxSwapLog { log_index: 1, emitter: AMM.into(), protocol: "uniswap_v3_style".into(), pool_id: None, fee_pips: None }],
                unparsed_transfers: 0,
            }],
            eth,
        }
    }

    #[test]
    fn reads_a_round_trip_with_a_fresh_propamm() {
        let labels = tlm_classify::TakerLabels::new(&[]).unwrap();
        let (mut fills, mut txs, mut pools) = (Vec::new(), Vec::new(), BTreeMap::new());
        day_rows(&round_trip_day(), &labels, &mut fills, &mut txs, &mut pools).unwrap();
        assert_eq!(fills.len(), 1);
        assert!(fills[0].amm_leg && fills[0].fills_in_tx == 1 && fills[0].class == "unlabelled_direct_contract");
        let tx = &txs[0];
        assert!(tx.own_inventory && !tx.signer_sends_eth && tx.token_rule_gain);
        // +4 USDC less 0.001 ETH at 2,001.
        assert!((tx.net_after_builder_usd.unwrap() - 1.999).abs() < 1e-9);
        assert_eq!(tx.outcome, Outcome::Gain);
        assert!(tx.opposite && tx.round_trip);
        assert_eq!((tx.propamm_price, tx.amm_price), (Some(2000.0), Some(2004.0)));
        assert_eq!(tx.fresh, Some(Fresh::Propamm));
        // AMM leg: sold 1 ETH for 2,004 with the mid at 2,001.
        assert!((tx.amm_gain_usd.unwrap() - 3.0).abs() < 1e-9);
        assert!((tx.half_spread_usd + 1.0).abs() < 1e-9);
        let pool = &pools[&("uniswap_v3_style".to_string(), AMM.to_string(), None)];
        assert_eq!((pool.txs, pool.notional_usd, pool.marked_notional_usd), (1, 2004.0, 2004.0));
    }

    #[test]
    fn a_route_through_weth_is_opposite_but_not_a_round_trip() {
        let mut day = round_trip_day();
        // The AMM leg pays another token for the WETH instead of USDC.
        let other = "0x00000000000000000000000000000000000000dd";
        day.flows[0].flows[3] = transfer(other, AMM, BOT, 7);
        let labels = tlm_classify::TakerLabels::new(&[]).unwrap();
        let (mut fills, mut txs, mut pools) = (Vec::new(), Vec::new(), BTreeMap::new());
        day_rows(&day, &labels, &mut fills, &mut txs, &mut pools).unwrap();
        let tx = &txs[0];
        assert!(tx.opposite && !tx.round_trip && tx.fresh.is_none());
        assert_eq!(tx.outcome, Outcome::NotPriced);
    }
}
