//! Token and ETH flows of every PropAMM fill transaction, one stage per day
//! (`fill_tx_flows.ndjson` next to the `propamm-report` stages):
//!
//! - ERC-20 `Transfer` logs and WETH deposits and withdrawals, from Xatu logs;
//! - native ETH moved by call frames that did not revert (a frame under a
//!   reverted frame is reverted too), top-level value included, from Xatu
//!   traces;
//! - the AMM swap logs (`OTHER_SWAP_TOPICS`) in the transaction;
//! - the block's base fee.
//!
//! Separate from `propamm-report` so its existing stages do not change.

use crate::propamm_pool_calls::projection;
use crate::propamm_report::{day_plan, load_settings, Settings};
use crate::{parquet_text, parquet_u64, propamm_payments, read_ndjson, write_ndjson, xatu_reader};
use parquet::file::reader::FileReader;
use parquet::record::RowAccessor;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::ExitCode;
use tlm_model::{PropammEvent, PropammEventKind, PropammFillTxFlows, TxFlow, TxFlowKind, TxSwapLog};

pub(crate) fn propamm_fill_flows_cmd(v: Vec<String>) -> ExitCode {
    let mut settings = match load_settings(&v, "propamm-fill-flows") {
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
            eprintln!("Usage: tembri propamm-fill-flows --config config/propamm_reports.toml [--date YYYY-MM-DD | --from YYYY-MM-DD --to YYYY-MM-DD]");
            return ExitCode::from(2);
        }
    }
    let mut failed = false;
    for date in &settings.dates {
        match run_day(&settings, date) {
            Ok((txs, flows, unparsed)) => println!("{date}: {txs} fill transactions, {flows} flows, {unparsed} unparsed transfers"),
            Err(error) => {
                eprintln!("PropAMM fill flows for {date} failed: {error}");
                failed = true;
            }
        }
    }
    if failed { ExitCode::from(1) } else { ExitCode::SUCCESS }
}

#[derive(Default)]
struct TxParts {
    block_number: u64,
    tx_position: u32,
    /// (log index, flow) so flows keep log order.
    log_flows: Vec<(u32, TxFlow)>,
    swaps: Vec<TxSwapLog>,
    unparsed: u32,
    frames: Vec<Frame>,
    seen_in_logs: bool,
}

struct Frame {
    trace_address: Vec<u32>,
    from: String,
    to: String,
    value: u128,
    reverted: bool,
}

fn run_day(settings: &Settings, date: &str) -> Result<(usize, usize, u32), String> {
    let (plan, _) = day_plan(settings, date)?;
    let dir = settings.output_dir.join(date);
    let events: Vec<PropammEvent> = read_ndjson(&dir.join("events.ndjson"))?;
    let mut parts: HashMap<String, TxParts> = HashMap::new();
    for event in events.iter().filter(|event| event.kind == PropammEventKind::Fill) {
        let entry = parts.entry(event.tx_hash.to_ascii_lowercase()).or_default();
        entry.block_number = event.block_number;
        entry.tx_position = event.tx_position;
    }
    let selected = |block: u64| plan.block_numbers.as_ref().is_none_or(|blocks| blocks.contains(&block));
    let mut base_fees = HashMap::new();
    for partition in &plan.partitions {
        let traces = partition.join("traces.parquet");
        if !traces.is_file() {
            return Err(format!("{} is missing; fetch the traces dataset (tembri fetch-xatu --datasets traces)", traces.display()));
        }
        for (block, header) in propamm_payments::read_blocks(&partition.join("blocks.parquet"), &selected)? {
            base_fees.insert(block, header.base_fee_per_gas);
        }
        read_logs(&partition.join("logs.parquet"), &mut parts)?;
        read_frames(&traces, &mut parts)?;
    }

    let mut rows = Vec::new();
    let (mut flow_count, mut unparsed) = (0, 0);
    for (tx_hash, tx) in parts {
        if !tx.seen_in_logs {
            return Err(format!("fill transaction {tx_hash} has no logs in Xatu"));
        }
        if tx.frames.is_empty() {
            return Err(format!("fill transaction {tx_hash} has no traces in Xatu"));
        }
        let base_fee_per_gas =
            *base_fees.get(&tx.block_number).ok_or_else(|| format!("block {} is missing from Xatu blocks", tx.block_number))?;
        let mut log_flows = tx.log_flows;
        log_flows.sort_by_key(|(index, _)| *index);
        let mut flows: Vec<TxFlow> = log_flows.into_iter().map(|(_, flow)| flow).collect();
        flows.extend(native_flows(tx.frames));
        let mut swaps = tx.swaps;
        swaps.sort_by_key(|swap| swap.log_index);
        flow_count += flows.len();
        unparsed += tx.unparsed;
        rows.push(PropammFillTxFlows {
            block_number: tx.block_number,
            tx_hash,
            tx_position: tx.tx_position,
            base_fee_per_gas,
            flows,
            swaps,
            unparsed_transfers: tx.unparsed,
        });
    }
    rows.sort_by_key(|row| (row.block_number, row.tx_position));
    write_ndjson(&dir.join("fill_tx_flows.ndjson"), &rows)?;
    Ok((rows.len(), flow_count, unparsed))
}

/// Native ETH moved by frames that did not revert and whose ancestors did
/// not revert.
fn native_flows(mut frames: Vec<Frame>) -> Vec<TxFlow> {
    frames.sort_by(|left, right| left.trace_address.cmp(&right.trace_address));
    let reverted: Vec<Vec<u32>> = frames.iter().filter(|frame| frame.reverted).map(|frame| frame.trace_address.clone()).collect();
    frames
        .into_iter()
        .filter(|frame| frame.value > 0 && !reverted.iter().any(|path| frame.trace_address.starts_with(path)))
        .map(|frame| TxFlow { kind: TxFlowKind::Native, asset: tlm_classify::flows::ETH.into(), from: frame.from, to: frame.to, amount: frame.value })
        .collect()
}

fn read_logs(path: &PathBuf, parts: &mut HashMap<String, TxParts>) -> Result<(), String> {
    let reader = xatu_reader(path)?;
    let names = ["transaction_hash", "log_index", "address", "topic0", "topic1", "topic2", "topic3", "data"];
    let (projection, index) = projection(&reader, path, &names)?;
    let [tx_hash, log_index, address, topic0, topic1, topic2, topic3, data] = index[..] else {
        unreachable!("eight columns requested")
    };
    for row in reader.get_row_iter(Some(projection)).map_err(|e| e.to_string())? {
        let row = row.map_err(|e| e.to_string())?;
        let Some(hash) = parquet_text(&row, tx_hash) else { continue };
        let Some(tx) = parts.get_mut(&hash) else { continue };
        tx.seen_in_logs = true;
        let emitter = parquet_text(&row, address).unwrap_or_default();
        let topic = parquet_text(&row, topic0).unwrap_or_default();
        let topics: Vec<String> = [topic1, topic2, topic3].into_iter().map_while(|column| parquet_text(&row, column)).collect();
        let data = parquet_text(&row, data);
        let log_index = u32::try_from(parquet_u64(&row, log_index)?).map_err(|e| e.to_string())?;
        match tlm_classify::flows::log_flow(&emitter, &topic, &topics, data.as_deref()) {
            Ok(Some(flow)) => tx.log_flows.push((log_index, flow)),
            Ok(None) => {}
            Err(()) => tx.unparsed += 1,
        }
        if let Some(swap) = tlm_classify::flows::swap_log(log_index, &emitter, &topic, &topics, data.as_deref()) {
            tx.swaps.push(swap);
        }
    }
    Ok(())
}

fn read_frames(path: &PathBuf, parts: &mut HashMap<String, TxParts>) -> Result<(), String> {
    let reader = xatu_reader(path)?;
    let names = ["transaction_hash", "action_from", "action_to", "action_value", "action_type", "trace_address", "error", "result_address"];
    let (projection, index) = projection(&reader, path, &names)?;
    let [tx_hash, from, to, value, kind, trace_address, error, created] = index[..] else {
        unreachable!("eight columns requested")
    };
    for row in reader.get_row_iter(Some(projection)).map_err(|e| e.to_string())? {
        let row = row.map_err(|e| e.to_string())?;
        let Some(hash) = parquet_text(&row, tx_hash) else { continue };
        let Some(tx) = parts.get_mut(&hash) else { continue };
        if parquet_text(&row, kind).as_deref() == Some("reward") {
            continue;
        }
        let path_text = parquet_text(&row, trace_address);
        tx.frames.push(Frame {
            trace_address: crate::propamm_project::parse_trace_address(path_text.as_deref())?,
            from: parquet_text(&row, from).unwrap_or_default(),
            // A create frame sends its value to the new contract.
            to: parquet_text(&row, to).or_else(|| parquet_text(&row, created)).unwrap_or_default(),
            value: propamm_payments::le_wei(row.get_bytes(value).map_err(|e| e.to_string())?.data())?,
            reverted: parquet_text(&row, error).is_some_and(|error| !error.is_empty()),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(path: &[u32], value: u128, reverted: bool) -> Frame {
        Frame { trace_address: path.to_vec(), from: "0xa".into(), to: "0xb".into(), value, reverted }
    }

    #[test]
    fn drops_value_under_reverted_frames() {
        let frames = vec![
            frame(&[], 10, false),
            frame(&[0], 0, true),
            frame(&[0, 1], 3, false),
            frame(&[1], 4, false),
            frame(&[2], 5, true),
        ];
        let amounts: Vec<u128> = native_flows(frames).iter().map(|flow| flow.amount).collect();
        assert_eq!(amounts, vec![10, 4]);
    }
}
