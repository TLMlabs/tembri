//! All-in taker cost by taker class, PropAMMs against the Uniswap V3
//! comparison pools, over a period. Reads the `propamm-report` stages and the
//! `propamm-uniswap-txs` stages of every day; classifies both venues' takers
//! with the current `takers` table, so a label added later applies to both.
//!
//! Per fill: half-spread is the negated horizon-0 CEX markout (bp); builder
//! payment is the transaction's priority fee plus direct transfers to the fee
//! recipient, in USD at the block's ETH/USDT price, over the transaction's
//! WETH/stablecoin notional on that venue (bp); all-in is their sum. Every
//! mean is notional-weighted.

use crate::propamm_period::date_range;
use crate::propamm_report::{load_settings, Settings, KLINE_SYMBOLS};
use crate::propamm_uniswap::UniswapInFillTx;
use crate::{read_cex_series, read_ndjson, write_ndjson};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use tlm_model::{PropammBuilderPayment, PropammCexMarkout, PropammEvent, PropammEventKind, PropammTakerLabel, PropammTxEnvelope};

pub(crate) const PROPAMM: &str = "propamm";
pub(crate) const UNISWAP: &str = "uniswap_v3";

/// Quiet: the ETH/USDT price moved less than this from 5 s before the block
/// timestamp to 1 s after it.
const QUIET_MOVE_BP: f64 = 1.0;
/// A price older than this (seconds) leaves quiet undecided.
const QUIET_MAX_AGE_S: u64 = 4;
/// A fill whose removal moves its cell by more than this (bp) is flagged.
const OUTLIER_BP: f64 = 1.0;

/// One priced fill with a payment row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CostFill {
    pub venue: &'static str,
    pub class: String,
    pub tx_hash: String,
    pub log_index: u32,
    pub block_number: u64,
    pub notional_usd: f64,
    pub half_spread_bp: f64,
    pub payment_bp: f64,
    /// `None` when a price around the block is missing.
    pub quiet: Option<bool>,
    /// The only swap in its transaction: one fill on this venue and no other
    /// AMM swap log (Uniswap V2/V3/V4, Curve, Balancer V2, or PropAMM).
    pub single: bool,
    /// The earlier, looser rule: PropAMM transactions with no AMM swap log
    /// (any number of PropAMM fills); for Uniswap, the same as `single`.
    pub single_loose: bool,
}

impl CostFill {
    fn all_in_bp(&self) -> f64 {
        self.half_spread_bp + self.payment_bp
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct Cell {
    pub venue: String,
    pub class: String,
    pub size: String,
    pub fills: usize,
    pub notional_usd: f64,
    pub half_spread_bp: f64,
    pub payment_bp: f64,
    pub all_in_bp: f64,
    /// Fills whose removal alone moves `all_in_bp` by more than 1 bp.
    pub flagged: usize,
    /// `all_in_bp` without every flagged fill; `None` when none is flagged or
    /// nothing is left.
    pub all_in_without_flagged_bp: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct Outlier {
    pub venue: String,
    pub class: String,
    pub size: String,
    pub tx_hash: String,
    pub log_index: u32,
    pub block_number: u64,
    pub notional_usd: f64,
    pub all_in_bp: f64,
    pub cell_bp: f64,
    pub cell_without_bp: f64,
}

/// Notional-weighted means of a set of fills; `None` when it is empty or has
/// no notional.
fn weighted(fills: &[&CostFill]) -> Option<(f64, f64, f64, f64)> {
    let notional: f64 = fills.iter().map(|fill| fill.notional_usd).sum();
    (notional > 0.0).then(|| {
        let mean = |value: fn(&CostFill) -> f64| fills.iter().map(|fill| value(fill) * fill.notional_usd).sum::<f64>() / notional;
        (notional, mean(|fill| fill.half_spread_bp), mean(|fill| fill.payment_bp), mean(CostFill::all_in_bp))
    })
}

/// The cell of `fills`, and the fills whose removal alone moves its all-in
/// cost by more than `OUTLIER_BP`.
pub(crate) fn cell(venue: &str, class: &str, size: &str, fills: &[&CostFill]) -> Option<(Cell, Vec<Outlier>)> {
    let (notional, half_spread, payment, all_in) = weighted(fills)?;
    let total: f64 = fills.iter().map(|fill| fill.all_in_bp() * fill.notional_usd).sum();
    let mut outliers = Vec::new();
    for fill in fills {
        let rest = notional - fill.notional_usd;
        if rest <= 0.0 {
            continue;
        }
        let without = (total - fill.all_in_bp() * fill.notional_usd) / rest;
        if (without - all_in).abs() > OUTLIER_BP {
            outliers.push(Outlier {
                venue: venue.into(),
                class: class.into(),
                size: size.into(),
                tx_hash: fill.tx_hash.clone(),
                log_index: fill.log_index,
                block_number: fill.block_number,
                notional_usd: fill.notional_usd,
                all_in_bp: fill.all_in_bp(),
                cell_bp: all_in,
                cell_without_bp: without,
            });
        }
    }
    let flagged: BTreeSet<(&str, u32)> = outliers.iter().map(|row| (row.tx_hash.as_str(), row.log_index)).collect();
    let kept: Vec<&CostFill> =
        fills.iter().copied().filter(|fill| !flagged.contains(&(fill.tx_hash.as_str(), fill.log_index))).collect();
    let without_flagged = if flagged.is_empty() { None } else { weighted(&kept).map(|(_, _, _, all_in)| all_in) };
    let row = Cell {
        venue: venue.into(),
        class: class.into(),
        size: size.into(),
        fills: fills.len(),
        notional_usd: notional,
        half_spread_bp: half_spread,
        payment_bp: payment,
        all_in_bp: all_in,
        flagged: flagged.len(),
        all_in_without_flagged_bp: without_flagged,
    };
    Some((row, outliers))
}

/// Size buckets from the configured cuts: everything, under the last cut,
/// then each band.
pub(crate) fn size_buckets(cuts: &[f64]) -> Vec<(String, f64, f64)> {
    let label = |value: f64| {
        if value >= 1000.0 { format!("${}k", value / 1000.0) } else { format!("${value}") }
    };
    let mut buckets = vec![("all".to_string(), 0.0, f64::INFINITY)];
    if let Some(&last) = cuts.last() {
        buckets.push((format!("under {}", label(last)), 0.0, last));
    }
    let mut lower = 0.0;
    for &cut in cuts {
        buckets.push((if lower == 0.0 { format!("under {}", label(cut)) } else { format!("{}–{}", label(lower), label(cut)) }, lower, cut));
        lower = cut;
    }
    if let Some(&last) = cuts.last() {
        buckets.push((format!("at least {}", label(last)), last, f64::INFINITY));
    }
    buckets.dedup_by(|right, left| right.0 == left.0);
    buckets
}

/// Every cell for venue x class x size, over `fills` that pass `keep`.
pub(crate) fn cells(fills: &[CostFill], cuts: &[f64], keep: impl Fn(&CostFill) -> bool) -> (Vec<Cell>, Vec<Outlier>) {
    let kept: Vec<&CostFill> = fills.iter().filter(|fill| keep(fill)).collect();
    let classes: BTreeSet<&str> = kept.iter().map(|fill| fill.class.as_str()).collect();
    let (mut rows, mut outliers) = (Vec::new(), Vec::new());
    for venue in [PROPAMM, UNISWAP] {
        for class in std::iter::once("all").chain(classes.iter().copied()) {
            for (size, low, high) in size_buckets(cuts) {
                let group: Vec<&CostFill> = kept
                    .iter()
                    .copied()
                    .filter(|fill| fill.venue == venue && (class == "all" || fill.class == class))
                    .filter(|fill| fill.notional_usd >= low && fill.notional_usd < high)
                    .collect();
                if let Some((row, flagged)) = cell(venue, class, &size, &group) {
                    rows.push(row);
                    outliers.extend(flagged);
                }
            }
        }
    }
    (rows, outliers)
}

/// Quiet at Unix second `time`: the price 1 s after moved less than
/// `QUIET_MOVE_BP` from the price 5 s before.
pub(crate) fn quiet(eth: &tlm_classify::CexSeries, time: u64) -> Option<bool> {
    let price = |at: u64| eth.price_at(at).filter(|(_, age)| *age <= QUIET_MAX_AGE_S).map(|(price, _)| price);
    let (before, after) = (price(time.checked_sub(5)?)?, price(time + 1)?);
    Some(((after - before) / before).abs() * 1e4 < QUIET_MOVE_BP)
}

/// Counts of one venue's fills through each filter.
#[derive(Default)]
struct Coverage {
    priced: (usize, f64),
    paid: (usize, f64),
    quiet: (usize, f64),
    quiet_single: (usize, f64),
    quiet_single_loose: (usize, f64),
}

fn add(slot: &mut (usize, f64), notional: f64) {
    slot.0 += 1;
    slot.1 += notional;
}

pub(crate) fn propamm_taker_cost_cmd(v: Vec<String>) -> ExitCode {
    let mut settings = match load_settings(&v, "propamm-taker-cost") {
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
            eprintln!("Usage: tembri propamm-taker-cost --config config/propamm_reports.toml [--from YYYY-MM-DD --to YYYY-MM-DD]");
            return ExitCode::from(2);
        }
    }
    match run(&settings) {
        Ok(path) => {
            println!("wrote {}", path.display());
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("PropAMM taker cost failed: {error}");
            ExitCode::from(1)
        }
    }
}

/// The fills of one venue and day.
struct VenueDay<'a> {
    venue: &'static str,
    markouts: &'a [PropammCexMarkout],
    txs: &'a [PropammTxEnvelope],
    payments: &'a [PropammBuilderPayment],
    /// PropAMM fills per transaction (all pairs); empty for Uniswap.
    propamm_fills: &'a HashMap<String, usize>,
}

fn venue_fills(
    day: &VenueDay,
    labels: &tlm_classify::TakerLabels,
    eth: &tlm_classify::CexSeries,
    coverage: &mut Coverage,
    out: &mut Vec<CostFill>,
) -> Result<(), String> {
    let txs: HashMap<&str, &PropammTxEnvelope> = day.txs.iter().map(|tx| (tx.tx_hash.as_str(), tx)).collect();
    let payments: HashMap<&str, &PropammBuilderPayment> = day.payments.iter().map(|row| (row.tx_hash.as_str(), row)).collect();
    let mut tx_notional: HashMap<&str, (f64, usize)> = HashMap::new();
    for row in day.markouts {
        let entry = tx_notional.entry(row.fill_tx_hash.as_str()).or_default();
        entry.0 += row.stable_amount;
        entry.1 += 1;
    }
    for row in day.markouts {
        let Some(markout) = row.markout_0s_bp else { continue };
        add(&mut coverage.priced, row.stable_amount);
        let hash = row.fill_tx_hash.as_str();
        let Some(payment) = payments.get(hash) else { continue };
        let Some((eth_usd, _)) = eth.price_at(row.block_timestamp) else { continue };
        let tx = txs.get(hash).ok_or_else(|| format!("{} has no transaction envelope", row.fill_tx_hash))?;
        let (notional, rows_in_tx) = tx_notional[hash];
        if notional <= 0.0 {
            continue;
        }
        add(&mut coverage.paid, row.stable_amount);
        let paid_usd = (payment.priority_fee_wei + payment.direct_transfer_wei) as f64 / 1e18 * eth_usd;
        let (single, single_loose) = if day.venue == PROPAMM {
            let fills = day.propamm_fills.get(hash).copied().unwrap_or(0);
            (payment.other_swap_logs == 0 && fills == 1, payment.other_swap_logs == 0)
        } else {
            // `other_swap_logs` counts the comparison swaps themselves.
            (payment.other_swap_logs == 1 && rows_in_tx == 1, payment.other_swap_logs == 1)
        };
        let quiet = quiet(eth, row.block_timestamp);
        if quiet == Some(true) {
            add(&mut coverage.quiet, row.stable_amount);
            if single {
                add(&mut coverage.quiet_single, row.stable_amount);
            }
            if single_loose {
                add(&mut coverage.quiet_single_loose, row.stable_amount);
            }
        }
        out.push(CostFill {
            venue: day.venue,
            class: labels.classify(&row.sender, &tx.from, tx.to.as_deref()).0,
            tx_hash: row.fill_tx_hash.clone(),
            log_index: row.log_index,
            block_number: row.block_number,
            notional_usd: row.stable_amount,
            half_spread_bp: -markout,
            payment_bp: paid_usd / notional * 1e4,
            quiet,
            single,
            single_loose,
        });
    }
    Ok(())
}

fn run(settings: &Settings) -> Result<PathBuf, String> {
    let dates = &settings.dates;
    let (Some(first), Some(last)) = (dates.first(), dates.last()) else {
        return Err("no dates".into());
    };
    let labels_table: Vec<PropammTakerLabel> = read_ndjson(&settings.takers)?;
    let labels = tlm_classify::TakerLabels::new(&labels_table)?;
    let [eth_symbol, _] = KLINE_SYMBOLS;
    let mut fills = Vec::new();
    let mut coverage: BTreeMap<&str, Coverage> = BTreeMap::new();
    let mut in_fill = (0usize, 0.0f64);
    for date in dates {
        let dir = settings.output_dir.join(date);
        let stage = |name: &str| dir.join(format!("{name}.ndjson"));
        for name in ["builder_payments", "uniswap_v3_txs", "uniswap_v3_payments"] {
            if !stage(name).is_file() {
                return Err(format!(
                    "{} is missing; run tembri propamm-report and tembri propamm-uniswap-txs for {date}",
                    stage(name).display()
                ));
            }
        }
        let day = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(|_| format!("invalid date {date}"))?;
        let paths: Vec<String> = [day.pred_opt(), Some(day), day.succ_opt()]
            .into_iter()
            .flatten()
            .map(|day| settings.binance_dir.join(format!("{eth_symbol}-1s-{day}.csv")))
            .filter(|path| path.is_file())
            .map(|path| path.display().to_string())
            .collect();
        let eth = read_cex_series(&paths.join(","))?;
        let events: Vec<PropammEvent> = read_ndjson(&stage("events"))?;
        let mut propamm_fills: HashMap<String, usize> = HashMap::new();
        for event in events.iter().filter(|event| event.kind == PropammEventKind::Fill) {
            *propamm_fills.entry(event.tx_hash.clone()).or_default() += 1;
        }
        let none = HashMap::new();
        let propamm = (read_ndjson(&stage("cex_markouts"))?, read_ndjson(&stage("txs"))?, read_ndjson(&stage("builder_payments"))?);
        let uniswap = (
            read_ndjson(&stage("uniswap_v3_markouts"))?,
            read_ndjson(&stage("uniswap_v3_txs"))?,
            read_ndjson(&stage("uniswap_v3_payments"))?,
        );
        for (venue, (markouts, txs, payments), counts) in [(PROPAMM, &propamm, &propamm_fills), (UNISWAP, &uniswap, &none)] {
            let day = VenueDay { venue, markouts, txs, payments, propamm_fills: counts };
            venue_fills(&day, &labels, &eth, coverage.entry(venue).or_default(), &mut fills)?;
        }
        if stage("uniswap_v3_in_fill_txs").is_file() {
            for row in read_ndjson::<UniswapInFillTx>(&stage("uniswap_v3_in_fill_txs"))? {
                add(&mut in_fill, row.stable_amount);
            }
        }
    }

    let cuts = &settings.size_cuts_usd;
    let (main, outliers) = cells(&fills, cuts, |fill| fill.quiet == Some(true) && fill.single);
    let (loose, _) = cells(&fills, cuts, |fill| fill.quiet == Some(true) && fill.single_loose);

    let mut out = String::new();
    let _ = writeln!(out, "# PropAMM and Uniswap V3 taker cost by taker class: {first} to {last}\n");
    let _ = writeln!(
        out,
        "{} days. WETH/USDC and WETH/USDT fills, from the `propamm-report` and `propamm-uniswap-txs` stages in `{}`; taker classes from `{}` ({} labels).\n",
        dates.len(),
        settings.output_dir.display(),
        settings.takers.display(),
        labels_table.len()
    );
    let _ = writeln!(
        out,
        "- **Half-spread**: the negated horizon-0 Binance markout, in bp.\n- **Builder payment**: the transaction's priority fee plus direct transfers to the block's fee recipient, in USD at the block's ETH/USDT price, over the transaction's WETH/stablecoin notional on the venue, in bp.\n- **All-in**: half-spread plus builder payment.\n- **Quiet**: ETH/USDT moved less than {QUIET_MOVE_BP} bp from 5 s before the block timestamp to 1 s after.\n- **Single-swap**: the only swap in its transaction: one fill on the venue and no other swap log (Uniswap V2/V3/V4, Curve TokenExchange, Balancer V2, PropAMM). Uniswap swaps in PropAMM fill transactions are left out of the Uniswap side.\n- Every mean is weighted by stablecoin notional. A fill is flagged when removing it alone moves its cell's all-in cost by more than {OUTLIER_BP} bp.\n"
    );

    let _ = writeln!(out, "## Coverage\n");
    let _ = writeln!(out, "| Venue | Priced fills | With payment row | Quiet | Quiet, single-swap | Quiet, single-swap (loose rule) |\n|---|---:|---:|---:|---:|---:|");
    for (venue, row) in &coverage {
        let cell = |(fills, notional): (usize, f64)| format!("{fills} (${:.1}M)", notional / 1e6);
        let _ = writeln!(
            out,
            "| {venue} | {} | {} | {} | {} | {} |",
            cell(row.priced),
            cell(row.paid),
            cell(row.quiet),
            cell(row.quiet_single),
            cell(row.quiet_single_loose)
        );
    }
    let _ = writeln!(
        out,
        "\nUniswap swaps on the comparison pools inside PropAMM fill transactions, left out above: {} swaps, ${:.1}M.\n",
        in_fill.0,
        in_fill.1 / 1e6
    );
    let _ = writeln!(
        out,
        "The loose rule is the earlier one: PropAMM transactions with no AMM swap log, whatever their number of PropAMM fills. For Uniswap it is the same as the strict rule: one AMM swap log in the transaction.\n"
    );

    let under = size_buckets(cuts).get(1).map(|bucket| bucket.0.clone()).unwrap_or_else(|| "all".into());
    let find = |rows: &[Cell], venue: &str, class: &str, size: &str| rows.iter().find(|row| row.venue == venue && row.class == class && row.size == size).cloned();
    let bp = |value: f64| format!("{value:.2}");
    let opt = |value: Option<f64>| value.map_or("-".into(), |value| format!("{value:.2}"));
    let line = |row: &Cell| {
        format!(
            "{} | {:.1} | {} | {} | {} | {} | {}",
            row.fills,
            row.notional_usd / 1e6,
            bp(row.half_spread_bp),
            bp(row.payment_bp),
            bp(row.all_in_bp),
            row.flagged,
            opt(row.all_in_without_flagged_bp)
        )
    };
    let header = "| Fills | Notional ($M) | Half-spread | Builder payment | All-in | Flagged | All-in without flagged |";
    let rule = "|---:|---:|---:|---:|---:|---:|---:|";

    let _ = writeln!(out, "## Headline: aggregator flow, quiet single-swap, {under}\n");
    let _ = writeln!(out, "| Venue {header}\n|---{rule}");
    for venue in [PROPAMM, UNISWAP] {
        match find(&main, venue, "aggregator", &under) {
            Some(row) => {
                let _ = writeln!(out, "| {venue} | {} |", line(&row));
            }
            None => {
                let _ = writeln!(out, "| {venue} | no fills |||||||");
            }
        }
    }
    let _ = writeln!(out);

    let classes: BTreeSet<&str> = main.iter().map(|row| row.class.as_str()).filter(|class| *class != "all").collect();
    for size in [under.clone(), "all".to_string()] {
        let _ = writeln!(out, "## By taker class, quiet single-swap, {size}\n");
        let _ = writeln!(out, "| Class | Venue {header}\n|---|---{rule}");
        for class in std::iter::once("all").chain(classes.iter().copied()) {
            for venue in [PROPAMM, UNISWAP] {
                if let Some(row) = find(&main, venue, class, &size) {
                    let _ = writeln!(out, "| {class} | {venue} | {} |", line(&row));
                }
            }
        }
        let _ = writeln!(out);
    }

    let _ = writeln!(out, "## By taker class and size, quiet single-swap\n");
    let _ = writeln!(out, "| Class | Size | Venue {header}\n|---|---|---{rule}");
    for class in std::iter::once("all").chain(classes.iter().copied()) {
        for (size, _, _) in size_buckets(cuts).into_iter().skip(2) {
            for venue in [PROPAMM, UNISWAP] {
                if let Some(row) = find(&main, venue, class, &size) {
                    let _ = writeln!(out, "| {class} | {size} | {venue} | {} |", line(&row));
                }
            }
        }
    }
    let _ = writeln!(out);

    let _ = writeln!(out, "## All classes under the loose single-swap rule\n");
    let _ = writeln!(out, "| Size | Venue {header}\n|---|---{rule}");
    for (size, _, _) in size_buckets(cuts) {
        for venue in [PROPAMM, UNISWAP] {
            if let Some(row) = find(&loose, venue, "all", &size) {
                let _ = writeln!(out, "| {size} | {venue} | {} |", line(&row));
            }
        }
    }
    let _ = writeln!(out);

    let mut shown: Vec<&Outlier> = outliers.iter().filter(|row| row.class == "all" || row.class == "aggregator").collect();
    shown.sort_by(|left, right| {
        (right.cell_without_bp - right.cell_bp).abs().total_cmp(&(left.cell_without_bp - left.cell_bp).abs())
    });
    let _ = writeln!(
        out,
        "## Flagged fills\n\nCells for all classes and for aggregators; {} of {} flags. Every flag is in `taker_cost_outliers_{first}_{last}.ndjson`.\n",
        shown.len().min(40),
        outliers.len()
    );
    let _ = writeln!(out, "| Venue | Class | Size | Transaction | Notional (USD) | Fill all-in | Cell | Cell without it |\n|---|---|---|---|---:|---:|---:|---:|");
    for row in shown.iter().take(40) {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {:.0} | {} | {} | {} |",
            row.venue,
            row.class,
            row.size,
            row.tx_hash,
            row.notional_usd,
            bp(row.all_in_bp),
            bp(row.cell_bp),
            bp(row.cell_without_bp)
        );
    }

    write_ndjson(&settings.output_dir.join(format!("taker_cost_cells_{first}_{last}.ndjson")), &main)?;
    write_ndjson(&settings.output_dir.join(format!("taker_cost_outliers_{first}_{last}.ndjson")), &outliers)?;
    let path = settings.output_dir.join(format!("propamm_taker_cost_{first}_{last}.md"));
    fs::write(&path, out).map_err(|error| format!("{}: {error}", path.display()))?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(venue: &'static str, class: &str, notional: f64, half_spread: f64, payment: f64) -> CostFill {
        CostFill {
            venue,
            class: class.into(),
            tx_hash: format!("0x{notional}"),
            log_index: 0,
            block_number: 1,
            notional_usd: notional,
            half_spread_bp: half_spread,
            payment_bp: payment,
            quiet: Some(true),
            single: true,
            single_loose: true,
        }
    }

    #[test]
    fn cells_weight_by_notional_and_split_by_venue_class_and_size() {
        let fills = [
            fill(PROPAMM, "aggregator", 500.0, 2.0, 1.0),
            fill(PROPAMM, "aggregator", 1500.0, 4.0, 0.0),
            fill(UNISWAP, "aggregator", 2000.0, 5.0, 0.5),
            CostFill { quiet: Some(false), ..fill(UNISWAP, "aggregator", 3000.0, 9.0, 9.0) },
        ];
        let (rows, _) = cells(&fills, &[1000.0, 10000.0], |fill| fill.quiet == Some(true));
        let find = |venue: &str, size: &str| rows.iter().find(|row| row.venue == venue && row.class == "aggregator" && row.size == size).unwrap();
        let all = find(PROPAMM, "all");
        assert_eq!((all.fills, all.notional_usd), (2, 2000.0));
        // (500*2 + 1500*4) / 2000 = 3.5; payment (500*1) / 2000 = 0.25.
        assert_eq!((all.half_spread_bp, all.payment_bp, all.all_in_bp), (3.5, 0.25, 3.75));
        assert_eq!(find(PROPAMM, "under $1k").fills, 1);
        assert_eq!(find(PROPAMM, "$1k–$10k").fills, 1);
        assert_eq!(find(UNISWAP, "all").all_in_bp, 5.5);
        assert!(rows.iter().all(|row| row.venue != UNISWAP || row.fills == 1));
    }

    #[test]
    fn a_fill_that_moves_its_cell_by_more_than_one_bp_is_flagged() {
        let mut small: Vec<CostFill> = (0..9).map(|index| CostFill { log_index: index, ..fill(PROPAMM, "aggregator", 100.0, 1.0, 0.0) }).collect();
        small.push(fill(PROPAMM, "aggregator", 1000.0, 30.0, 0.0));
        let group: Vec<&CostFill> = small.iter().collect();
        let (row, outliers) = cell(PROPAMM, "aggregator", "all", &group).unwrap();
        // (900*1 + 1000*30) / 1900.
        assert!((row.all_in_bp - 30900.0 / 1900.0).abs() < 1e-9);
        assert_eq!((row.flagged, outliers.len()), (1, 1));
        assert_eq!(outliers[0].notional_usd, 1000.0);
        assert_eq!(outliers[0].cell_without_bp, 1.0);
        assert_eq!(row.all_in_without_flagged_bp, Some(1.0));
        // Equal fills: removing any one leaves the cell unchanged.
        let even: Vec<&CostFill> = small[..9].iter().collect();
        let (row, outliers) = cell(PROPAMM, "aggregator", "all", &even).unwrap();
        assert_eq!((row.flagged, outliers.len(), row.all_in_without_flagged_bp), (0, 0, None));
    }

    #[test]
    fn size_buckets_follow_the_cuts() {
        let names: Vec<String> = size_buckets(&[1000.0, 10000.0, 100000.0]).into_iter().map(|bucket| bucket.0).collect();
        assert_eq!(names, ["all", "under $100k", "under $1k", "$1k–$10k", "$10k–$100k", "at least $100k"]);
    }

    #[test]
    fn quiet_needs_a_small_move_and_fresh_prices() {
        const BASE: u64 = 1_788_998_400;
        let mut eth = tlm_classify::CexSeries::default();
        let csv: String = (0..20u64)
            .map(|second| {
                let price = if second < 12 { 2000.0 } else { 2001.0 };
                format!("{},{price},{price},{price},{price},1,0,0,1\n", (BASE + second) * 1000)
            })
            .collect();
        eth.add_binance_klines(&csv).unwrap();
        assert_eq!(quiet(&eth, BASE + 10), Some(true));
        // 2000 -> 2001 is 5 bp.
        assert_eq!(quiet(&eth, BASE + 12), Some(false));
        assert_eq!(quiet(&eth, BASE + 40), None);
    }
}
