# ADR: Atomic arbitrage in PropAMM fill transactions

**Date:** 2026-12-31
**Status:** Accepted

## Context

`2026-10-30-propamm-taker-classes.md` found atomic arbitrage among
direct-contract and delegated-account takers in one week, with a scratch
token-flow test on Xatu logs. That test ignored native ETH and payments to
the builder, and it was not in the pipeline. This ADR moves the test into
the pipeline and adds the AMM side of each fill transaction.

## Decision

Two commands, separate from `propamm-report` so its stages do not change.

**`tembri propamm-fill-flows`** writes `fill_tx_flows.ndjson` per day: for
every PropAMM fill transaction, its ERC-20 `Transfer` logs (two indexed
addresses; ERC-721 transfers are skipped), WETH `Deposit` and `Withdrawal`
logs, native ETH moved by call frames, the AMM swap logs
(`OTHER_SWAP_TOPICS`) and the block's base fee. A frame's ETH counts only
if neither it nor any frame above it reverted; Xatu marks only the frame
that reverted, so the test walks the trace address. Top-level value is a
frame like any other. Xatu `native_transfers` has one row per trace with
no revert flag, so the stage reads `traces` instead.

**`tembri propamm-arbitrage`** reads those stages and the `propamm-report`
stages. Its sample is the same as `propamm-taker-cost`: WETH/stablecoin
fills with a horizon-0 Binance markout, a builder-payment row and an
ETH/USDT price at the block. Rules:

- **AMM leg**: the fill transaction has at least one AMM swap log.
- **Split of fills**: (a) AMM leg; (b) no AMM leg and one PropAMM fill in
  the transaction (any pair), the strict single-swap rule; (c) no AMM leg
  and several PropAMM fills, what the loose rule adds.
- **Trader**: the transaction's signer, its target and the senders of its
  PropAMM fills, less PropAMM pools and AMM swap-log emitters. Flows are
  netted over this set, so flows among its members cancel. WETH and native
  ETH are one asset.
- **Own inventory**: the signer sends and receives no ERC-20 token, WETH
  included. Native ETH to or from the signer is allowed: on 2026-10-03,
  368 of the 379 direct-contract signers that moved anything moved only
  ETH (transaction value, or ETH swept back to the signer); the other 11
  only received tokens. True by
  construction when the signer is itself a fill sender (delegated and
  plain accounts). Whether the signer sends ETH is reported apart.
- **Net gain or loss after builder payments**: the trader's net flows
  valued at the block's Binance ETH/USDT price and $1 per USDC, USDT or
  DAI, less the priority fee. Direct transfers to the fee recipient are
  already in the flows. Not priced when any other token nets to non-zero.
  "After all fees" also takes off the base fee burned.
- **Earlier token test**, kept for comparison: ERC-20 `Transfer` logs only,
  WETH as its own token, no native ETH or payments; no token ends lower and
  at least one ends higher.
- **Opposite directions**: the taker's ETH change on the PropAMM fills
  (sum of signed WETH amounts) and on the AMM leg (minus the net ETH into
  all swap-log emitters) have opposite signs.
- **Round trip**: opposite directions, PropAMM fills all in one direction,
  an AMM leg where no token other than ETH and the three dollar
  stablecoins nets to non-zero at the emitters, and a Binance mid. An
  opposite transaction whose AMM side swaps ETH against another token is a
  route through WETH, not a round trip.
- **Fresh side** (round trips): the leg whose USD-per-ETH price is closer
  to the Binance mid at the block (`cex_mid_at_fill`). PropAMM price:
  stablecoin over WETH of the transaction's fills. AMM price: dollars over
  ETH at the emitters.
- **Profit decomposition** (round trips), in bp of PropAMM notional,
  notional-weighted over transactions: half-spread on the PropAMM fills
  (negated horizon-0 markout); the taker's gain on the AMM leg at the
  Binance mid, −(ETH into the emitters × mid + dollars into the
  emitters); the builder payment (priority fee plus direct transfers).
  Their sum is compared with the measured net.
- **AMM pools**: per swap-log emitter, or per pool id for the V4 pool
  manager and the Balancer vault. One transaction that swaps on several
  pools of a singleton gives one row with pool id `several`, because
  transfers show only the singleton's total. Notional is the dollar side
  of the emitter's net flows, else its ETH side at the mid. The taker
  markout uses only emitters whose flows are ETH against dollars. It is
  after the pool fee: the emitter's net flows include the fee the taker
  paid, so a positive markout is what the pool lost against the mid net
  of fee income. The fee tier comes from the V4 log; V2- and V3-style
  logs carry none. A last row gives the markout over all marked legs
  of every emitter: total taker gain over total marked notional.

Shares are pooled over the period, not means of daily shares. A
transaction takes the class of its largest priced fill.

## Consequences

- The measured net misses value that the trader sends outside the trader
  set. Two transactions checked by hand on 2026-10-03: one sends part of
  its proceeds in USDT to a third address; the other takes a flash loan and
  returns more WETH and ETH to a second contract that funded it, which is
  profit moved to another contract of the same operator. Both read as a
  loss. A third, on 2026-09-10, sends exactly its residual ETH to another
  address and ends at zero; 9% of direct-contract transactions end at
  exactly zero, reported as their own column. Payments to a builder's
  address other than the block's fee recipient also count as a loss. The
  gain share is therefore a lower bound, and for round trips the leg-based
  sum is the better profit measure; the report shows how often the two
  agree within 0.5 bp.
- An upper bound that also counted every address that only receives in the
  transaction was tried and dropped. Such addresses include stablecoin
  venues that emit no AMM swap log (the Sky LitePSM pocket receives USDC
  while DAI is minted) and builders' addresses, so the bound counted
  swap inputs and payments as profit.
- Dollar stablecoins are taken at $1, and the Binance mid is in USDT terms
  for both legs, which adds up to about a basis point of noise to the
  fresh-side test and the decomposition.
- The trader set is a heuristic. Aggregator and settlement transactions
  that pay the output to another recipient read as a loss, and their
  gain/loss shares should not be read as profit.
- Route hops through V2- and V3-style pools of forks share Uniswap's
  topics and are labelled `uniswap_v2_style` and `uniswap_v3_style`.
