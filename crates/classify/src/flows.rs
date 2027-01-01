//! Token and ETH flows inside one transaction, and the tests built on them:
//! net flows of a set of addresses, whether the signer moved anything, the
//! USD value of a net position, and the AMM leg of a fill transaction.

use crate::markout::{USDC, USDT, WETH};
use crate::payment::OTHER_SWAP_TOPICS;
use std::collections::{BTreeMap, HashSet};
use tlm_model::{TxFlow, TxFlowKind, TxSwapLog};

/// Native ETH as an asset.
pub const ETH: &str = "eth";
pub const DAI: &str = "0x6b175474e89094c44da98b954eedeac495271d0f";
pub const TRANSFER_TOPIC: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
pub const WETH_DEPOSIT_TOPIC: &str = "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c";
pub const WETH_WITHDRAWAL_TOPIC: &str = "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65";
/// Protocol names in the order of `OTHER_SWAP_TOPICS`.
pub const SWAP_PROTOCOLS: [&str; 5] = ["uniswap_v2_style", "uniswap_v3_style", "uniswap_v4", "curve", "balancer_v2"];
/// Dollar stablecoins counted at $1, with their decimals.
pub const USD_STABLES: [(&str, i32); 3] = [(USDC, 6), (USDT, 6), (DAI, 18)];

fn topic_address(topic: &str) -> Option<String> {
    let hex = topic.strip_prefix("0x")?;
    (hex.len() == 64).then(|| format!("0x{}", hex[24..].to_ascii_lowercase()))
}

/// The 32-byte word `index` of hex `data`, as u128; `None` when the data is
/// too short or the word exceeds u128.
fn word_u128(data: &str, index: usize) -> Option<u128> {
    let hex = data.strip_prefix("0x")?;
    let word = hex.get(index * 64..(index + 1) * 64)?;
    if word[..32].bytes().any(|byte| byte != b'0') {
        return None;
    }
    u128::from_str_radix(&word[32..], 16).ok()
}

/// The flow a log records, if any. `Ok(None)`: not a flow log (including
/// ERC-721 transfers, which index the token id). `Err(())`: a `Transfer`
/// log whose amount cannot be read as u128.
#[allow(clippy::result_unit_err)]
pub fn log_flow(emitter: &str, topic0: &str, topics: &[String], data: Option<&str>) -> Result<Option<TxFlow>, ()> {
    let emitter = emitter.to_ascii_lowercase();
    let topic0 = topic0.to_ascii_lowercase();
    let data = data.unwrap_or("0x");
    if topic0 == TRANSFER_TOPIC {
        if topics.len() != 2 {
            return Ok(None);
        }
        let (Some(from), Some(to)) = (topic_address(&topics[0]), topic_address(&topics[1])) else { return Err(()) };
        let amount = word_u128(data, 0).ok_or(())?;
        return Ok(Some(TxFlow { kind: TxFlowKind::Transfer, asset: emitter, from, to, amount }));
    }
    if emitter != WETH || topics.len() != 1 {
        return Ok(None);
    }
    let Some(account) = topic_address(&topics[0]) else { return Ok(None) };
    let Some(amount) = word_u128(data, 0) else { return Ok(None) };
    let weth = WETH.to_string();
    Ok(match topic0.as_str() {
        WETH_DEPOSIT_TOPIC => Some(TxFlow { kind: TxFlowKind::WethDeposit, asset: weth.clone(), from: weth, to: account, amount }),
        WETH_WITHDRAWAL_TOPIC => Some(TxFlow { kind: TxFlowKind::WethWithdrawal, asset: weth.clone(), from: account, to: weth, amount }),
        _ => None,
    })
}

/// The AMM swap log `topic0` marks, if it is one of `OTHER_SWAP_TOPICS`.
pub fn swap_log(log_index: u32, emitter: &str, topic0: &str, topics: &[String], data: Option<&str>) -> Option<TxSwapLog> {
    let topic0 = topic0.to_ascii_lowercase();
    let position = OTHER_SWAP_TOPICS.iter().position(|topic| *topic == topic0)?;
    let protocol = SWAP_PROTOCOLS[position];
    let pool_id = matches!(protocol, "uniswap_v4" | "balancer_v2").then(|| topics.first().map(|id| id.to_ascii_lowercase())).flatten();
    // V4 Swap data: amount0, amount1, sqrtPriceX96, liquidity, tick, fee.
    let fee_pips = (protocol == "uniswap_v4")
        .then(|| data.and_then(|data| word_u128(data, 5)).and_then(|fee| u32::try_from(fee).ok()))
        .flatten();
    Some(TxSwapLog { log_index, emitter: emitter.to_ascii_lowercase(), protocol: protocol.into(), pool_id, fee_pips })
}

/// How flows are read into assets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlowView {
    /// WETH and native ETH are one asset, `eth`; every flow counts.
    EthMerged,
    /// ERC-20 `Transfer` logs only, WETH as its own token; native ETH and
    /// WETH deposits and withdrawals are ignored.
    TransfersOnly,
}

fn view_asset(flow: &TxFlow, view: FlowView) -> Option<&str> {
    match view {
        FlowView::EthMerged => Some(if flow.asset == WETH { ETH } else { flow.asset.as_str() }),
        FlowView::TransfersOnly => (flow.kind == TxFlowKind::Transfer).then_some(flow.asset.as_str()),
    }
}

/// Net flow of each asset into the set `members` (positive: received).
/// Flows between members cancel. Assets that net to zero are kept as zero
/// only if they moved across the set's boundary.
pub fn net_flows(flows: &[TxFlow], members: &HashSet<&str>, view: FlowView) -> Result<BTreeMap<String, i128>, String> {
    let mut net: BTreeMap<String, i128> = BTreeMap::new();
    for flow in flows {
        let Some(asset) = view_asset(flow, view) else { continue };
        let (into, out_of) = (members.contains(flow.to.as_str()), members.contains(flow.from.as_str()));
        if into == out_of {
            continue;
        }
        let amount = i128::try_from(flow.amount).map_err(|_| format!("flow of {} exceeds i128", flow.asset))?;
        let entry = net.entry(asset.to_string()).or_default();
        *entry = if into { entry.checked_add(amount) } else { entry.checked_sub(amount) }.ok_or("net flow overflows i128")?;
    }
    Ok(net)
}

/// Whether `account` sent or received anything in these flows.
pub fn moves(flows: &[TxFlow], account: &str) -> bool {
    flows.iter().any(|flow| flow.from == account || flow.to == account)
}

/// USD value of a net position (`EthMerged` view): ETH at `eth_usd`, the
/// `USD_STABLES` at $1. `None` when another asset has a non-zero net.
pub fn usd_value(net: &BTreeMap<String, i128>, eth_usd: f64) -> Option<f64> {
    let mut value = 0.0;
    for (asset, amount) in net {
        if *amount == 0 {
            continue;
        }
        if asset == ETH {
            value += *amount as f64 / 1e18 * eth_usd;
        } else if let Some((_, decimals)) = USD_STABLES.iter().find(|(token, _)| token == asset) {
            value += *amount as f64 / 10f64.powi(*decimals);
        } else {
            return None;
        }
    }
    Some(value)
}

/// Dollar stablecoin part of a net position, in USD.
pub fn stable_usd(net: &BTreeMap<String, i128>) -> f64 {
    USD_STABLES
        .iter()
        .filter_map(|(token, decimals)| net.get(*token).map(|amount| *amount as f64 / 10f64.powi(*decimals)))
        .sum()
}

/// The earlier token test: no token ends lower and at least one ends higher.
pub fn no_loss_some_gain(net: &BTreeMap<String, i128>) -> bool {
    net.values().all(|amount| *amount >= 0) && net.values().any(|amount| *amount > 0)
}

/// The AMM side of a transaction, from the net flows into the AMM contracts
/// (`EthMerged` view).
#[derive(Clone, Debug, PartialEq)]
pub struct AmmLeg {
    /// ETH the AMMs received, in ETH (negative: the AMMs paid ETH out).
    pub eth_in: f64,
    /// Dollar stablecoins the AMMs received, in USD.
    pub stable_in_usd: f64,
    /// Some other asset nets to non-zero at the AMMs: the leg is not a plain
    /// ETH/dollar trade.
    pub other_assets: bool,
}

impl AmmLeg {
    pub fn from_net(net: &BTreeMap<String, i128>) -> Self {
        let stable_tokens: Vec<&str> = USD_STABLES.iter().map(|(token, _)| *token).collect();
        AmmLeg {
            eth_in: net.get(ETH).copied().unwrap_or(0) as f64 / 1e18,
            stable_in_usd: stable_usd(net),
            other_assets: net.iter().any(|(asset, amount)| *amount != 0 && asset != ETH && !stable_tokens.contains(&asset.as_str())),
        }
    }

    /// USD per ETH the taker traded at, when the leg swaps ETH against
    /// dollars in one direction only.
    pub fn price(&self) -> Option<f64> {
        (!self.other_assets && self.eth_in != 0.0 && self.stable_in_usd != 0.0 && self.eth_in.signum() != self.stable_in_usd.signum())
            .then(|| (self.stable_in_usd / self.eth_in).abs())
    }

    /// The taker's gain on this leg valued at `mid` (USD per ETH).
    pub fn gain_usd(&self, mid: f64) -> Option<f64> {
        (!self.other_assets).then(|| -(self.eth_in * mid + self.stable_in_usd))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(address: &str) -> String {
        format!("0x000000000000000000000000{}", &address[2..])
    }

    fn word(value: u128) -> String {
        format!("{value:064x}")
    }

    fn flow(kind: TxFlowKind, asset: &str, from: &str, to: &str, amount: u128) -> TxFlow {
        TxFlow { kind, asset: asset.into(), from: from.into(), to: to.into(), amount }
    }

    const A: &str = "0x00000000000000000000000000000000000000aa";
    const B: &str = "0x00000000000000000000000000000000000000bb";
    const POOL: &str = "0x00000000000000000000000000000000000000cc";

    #[test]
    fn reads_transfers_and_weth_wraps_and_skips_nft_transfers() {
        let data = format!("0x{}", word(5));
        let transfer = log_flow(USDC, TRANSFER_TOPIC, &[topic(A), topic(B)], Some(&data)).unwrap().unwrap();
        assert_eq!(transfer, flow(TxFlowKind::Transfer, USDC, A, B, 5));
        assert_eq!(log_flow(USDC, TRANSFER_TOPIC, &[topic(A), topic(B), topic(POOL)], Some(&data)), Ok(None));
        let deposit = log_flow(WETH, WETH_DEPOSIT_TOPIC, &[topic(A)], Some(&data)).unwrap().unwrap();
        assert_eq!(deposit, flow(TxFlowKind::WethDeposit, WETH, WETH, A, 5));
        let withdrawal = log_flow(WETH, WETH_WITHDRAWAL_TOPIC, &[topic(A)], Some(&data)).unwrap().unwrap();
        assert_eq!(withdrawal, flow(TxFlowKind::WethWithdrawal, WETH, A, WETH, 5));
        let huge = format!("0x{}{}", "1".repeat(32), "0".repeat(32));
        assert_eq!(log_flow(USDC, TRANSFER_TOPIC, &[topic(A), topic(B)], Some(&huge)), Err(()));
    }

    #[test]
    fn reads_v4_pool_id_and_fee() {
        let data = format!("0x{}{}{}{}{}{}", word(1), word(2), word(3), word(4), word(5), word(500));
        let id = format!("0x{}", "ab".repeat(32));
        let log = swap_log(7, POOL, OTHER_SWAP_TOPICS[2], &[id.clone(), topic(A)], Some(&data)).unwrap();
        assert_eq!((log.protocol.as_str(), log.pool_id.as_deref(), log.fee_pips), ("uniswap_v4", Some(id.as_str()), Some(500)));
        let v3 = swap_log(8, POOL, OTHER_SWAP_TOPICS[1], &[topic(A), topic(B)], None).unwrap();
        assert_eq!((v3.pool_id, v3.fee_pips), (None, None));
        assert!(swap_log(9, POOL, TRANSFER_TOPIC, &[], None).is_none());
    }

    #[test]
    fn merges_weth_and_native_eth_and_cancels_internal_flows() {
        // A wraps 2 ETH, sends 2 WETH to the pool, gets 5,000 USDC, and moves
        // 1 USDC to B (both members).
        let flows = vec![
            flow(TxFlowKind::Native, ETH, A, WETH, 2_000_000_000_000_000_000),
            flow(TxFlowKind::WethDeposit, WETH, WETH, A, 2_000_000_000_000_000_000),
            flow(TxFlowKind::Transfer, WETH, A, POOL, 2_000_000_000_000_000_000),
            flow(TxFlowKind::Transfer, USDC, POOL, A, 5_000_000_000),
            flow(TxFlowKind::Transfer, USDC, A, B, 1_000_000),
        ];
        let members: HashSet<&str> = [A, B].into();
        let merged = net_flows(&flows, &members, FlowView::EthMerged).unwrap();
        assert_eq!(merged[ETH], -2_000_000_000_000_000_000);
        assert_eq!(merged[USDC], 5_000_000_000);
        assert_eq!(usd_value(&merged, 2_400.0), Some(200.0));
        let transfers = net_flows(&flows, &members, FlowView::TransfersOnly).unwrap();
        assert_eq!(transfers[WETH], -2_000_000_000_000_000_000);
        assert!(!transfers.contains_key(ETH));
        assert!(!no_loss_some_gain(&transfers));
        assert!(moves(&flows, B) && !moves(&flows, POOL.replace("cc", "dd").as_str()));

        let pool: HashSet<&str> = [POOL].into();
        let leg = AmmLeg::from_net(&net_flows(&flows, &pool, FlowView::EthMerged).unwrap());
        assert_eq!((leg.eth_in, leg.stable_in_usd, leg.other_assets), (2.0, -5_000.0, false));
        assert_eq!(leg.price(), Some(2_500.0));
        // Sold 2 ETH for $5,000 while the reference was $2,400: $200 gained.
        assert_eq!(leg.gain_usd(2_400.0), Some(200.0));
    }

    #[test]
    fn leaves_unpriced_assets_unvalued() {
        let other = "0x00000000000000000000000000000000000000ee";
        let net: BTreeMap<String, i128> = [(other.to_string(), 1), (ETH.to_string(), 0)].into();
        assert_eq!(usd_value(&net, 2_000.0), None);
        let leg = AmmLeg::from_net(&net);
        assert!(leg.other_assets && leg.price().is_none() && leg.gain_usd(2_000.0).is_none());
        let zero: BTreeMap<String, i128> = [(other.to_string(), 0)].into();
        assert_eq!(usd_value(&zero, 2_000.0), Some(0.0));
    }
}
