//! Transaction envelopes and builder payments of the Uniswap V3 comparison
//! swaps, one set of stages per day next to the `propamm-report` stages:
//!
//! - `uniswap_v3_txs.ndjson`: signer and target of every transaction in
//!   `uniswap_v3_markouts.ndjson`, for taker classes;
//! - `uniswap_v3_payments.ndjson`: what those transactions paid their block's
//!   builder, with their swap-log count (`other_swap_logs` here includes the
//!   comparison swaps themselves);
//! - `uniswap_v3_in_fill_txs.ndjson`: swaps on the comparison pools inside
//!   PropAMM fill transactions, which `propamm-report` leaves out of the
//!   comparison.
//!
//! Separate from `propamm-report` so its existing stages do not change.

use crate::propamm_report::{day_plan, load_settings, Settings};
use crate::{propamm_payments, propamm_project, read_ndjson, write_ndjson};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::process::ExitCode;
use tlm_model::{PropammCexMarkout, PropammEvent, PropammEventKind, PropammTxEnvelope};

/// A comparison-pool swap inside a PropAMM fill transaction.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct UniswapInFillTx {
    pub block_number: u64,
    pub tx_hash: String,
    pub log_index: u32,
    pub pool: String,
    /// Stablecoin amount of the swap, in token units.
    pub stable_amount: f64,
}

pub(crate) fn propamm_uniswap_txs_cmd(v: Vec<String>) -> ExitCode {
    let mut settings = match load_settings(&v, "propamm-uniswap-txs") {
        Ok(settings) => settings,
        Err(code) => return code,
    };
    let value = |name: &str| v.windows(2).find(|window| window[0] == name).map(|window| window[1].clone());
    match (value("--from"), value("--to")) {
        (Some(from), Some(to)) => match crate::propamm_period::date_range(&from, &to) {
            Ok(dates) => settings.dates = dates,
            Err(error) => {
                eprintln!("{error}");
                return ExitCode::from(2);
            }
        },
        (None, None) => {}
        _ => {
            eprintln!("Usage: tembri propamm-uniswap-txs --config config/propamm_reports.toml [--date YYYY-MM-DD | --from YYYY-MM-DD --to YYYY-MM-DD]");
            return ExitCode::from(2);
        }
    }
    let mut failed = false;
    for date in &settings.dates {
        match run_day(&settings, date) {
            Ok((txs, in_fill)) => println!("{date}: {txs} Uniswap V3 transactions, {in_fill} swaps inside PropAMM fill transactions"),
            Err(error) => {
                eprintln!("Uniswap V3 transactions for {date} failed: {error}");
                failed = true;
            }
        }
    }
    if failed { ExitCode::from(1) } else { ExitCode::SUCCESS }
}

fn run_day(settings: &Settings, date: &str) -> Result<(usize, usize), String> {
    let (plan, _) = day_plan(settings, date)?;
    let dir = settings.output_dir.join(date);
    let stage = |name: &str| dir.join(format!("{name}.ndjson"));
    let swaps: Vec<PropammCexMarkout> = read_ndjson(&stage("uniswap_v3_markouts"))?;
    let wanted: HashSet<String> = swaps.iter().map(|row| row.fill_tx_hash.to_ascii_lowercase()).collect();

    let selected = |block: u64| plan.block_numbers.as_ref().is_none_or(|blocks| blocks.contains(&block));
    let mut envelopes = Vec::new();
    for partition in &plan.partitions {
        for tx in propamm_project::read_txs(&partition.join("transactions.parquet"), "", &selected)? {
            if wanted.contains(&tx.hash) {
                envelopes.push(PropammTxEnvelope {
                    block_number: tx.block_number,
                    from: tx.from.clone().ok_or_else(|| format!("transaction {} has no sender", tx.hash))?,
                    tx_hash: tx.hash,
                    tx_position: tx.index,
                    to: tx.to,
                    max_priority_fee_per_gas: tx.max_priority_fee_per_gas,
                });
            }
        }
    }
    envelopes.sort_by_key(|tx| (tx.block_number, tx.tx_position));
    if envelopes.len() != wanted.len() {
        return Err(format!("{} of {} Uniswap V3 transactions found in Xatu", envelopes.len(), wanted.len()));
    }
    let payments = propamm_payments::read_builder_payments(&plan, &wanted)?
        .ok_or("native_transfers.parquet is missing for the day; payments would be incomplete")?;

    // Comparison-pool swaps inside PropAMM fill transactions.
    let pools: HashMap<&str, &tlm_classify::UniswapV3Pool> =
        settings.uniswap_v3_pools.iter().map(|pool| (pool.address.as_str(), pool)).collect();
    let addresses: BTreeSet<String> = pools.keys().map(|address| address.to_string()).collect();
    let events: Vec<PropammEvent> = read_ndjson(&stage("events"))?;
    let fill_txs: HashSet<&str> =
        events.iter().filter(|event| event.kind == PropammEventKind::Fill).map(|event| event.tx_hash.as_str()).collect();
    let mut in_fill = Vec::new();
    for log in propamm_project::read_plan_logs(&plan, &addresses)? {
        if !log.topic0.eq_ignore_ascii_case(tlm_classify::UNISWAP_V3_SWAP_TOPIC) || !fill_txs.contains(log.tx_hash.as_str()) {
            continue;
        }
        let pool = pools[log.address.as_str()];
        let Some(event) = tlm_classify::uniswap_v3_fill(
            pool,
            "uniswap_v3",
            log.block_number,
            None,
            &log.tx_hash,
            log.tx_index,
            log.log_index,
            &log.topics,
            log.data.as_deref().unwrap_or("0x"),
        )?
        else {
            continue;
        };
        let terms = event.fill.as_ref().ok_or("decoded swap has no terms")?;
        // Both comparison pools pair WETH with a six-decimal stablecoin.
        let stable_raw = if terms.token_in.eq_ignore_ascii_case(tlm_classify::markout::WETH) { terms.amount_out } else { terms.amount_in };
        in_fill.push(UniswapInFillTx {
            block_number: log.block_number,
            tx_hash: log.tx_hash.clone(),
            log_index: log.log_index,
            pool: pool.address.clone(),
            stable_amount: stable_raw as f64 / 1e6,
        });
    }

    write_ndjson(&stage("uniswap_v3_txs"), &envelopes)?;
    write_ndjson(&stage("uniswap_v3_payments"), &payments)?;
    write_ndjson(&stage("uniswap_v3_in_fill_txs"), &in_fill)?;
    Ok((envelopes.len(), in_fill.len()))
}
