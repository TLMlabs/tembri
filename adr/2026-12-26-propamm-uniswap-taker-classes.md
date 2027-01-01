# ADR: Taker classes on the Uniswap V3 comparison pools

**Date:** 2026-12-26
**Status:** Accepted

## Context

The PropAMM report compares PropAMM fills with swaps on the two 0.05%
Uniswap V3 WETH/stablecoin pools. Over 2026-09-10 to 2026-10-09 the
Uniswap side's notional-weighted all-in cost under $100k (quiet,
single-swap) was below the 5 bp pool fee. That suggests the two sides
hold different takers. The PropAMM taker classes
(`2026-10-30-propamm-taker-classes.md`) were only applied to PropAMM fills.

## Evidence

- The two largest callers of the Uniswap pools, `0x51c72848…` and
  `0xbdb3ba9f…`, are verified contracts named `Bot`. Together they carry
  57% of Uniswap notional over the 30 days.
- Most other large callers are Uniswap's own routers. Their mainnet
  addresses are listed in `Uniswap/universal-router`
  `deploy-addresses/mainnet.json` (Universal Router V1 to V2.3.1) and in
  Uniswap's V3 deployments (SwapRouter, SwapRouter02), and Sourcify names
  them.
- Sourcify also names aggregators that were not in the table: 0x
  `MainnetSettler` and a second `AllowanceHolder`, 1inch
  `AggregationRouterV6`, Velora `AugustusV6`, MetaMask `MetaSwap`, an OKX
  DEX adaptor, `TransitSwapRouterV5`, `TychoRouterV3`, `Tokenlon` and
  Mayan `MayanForwarder2`.

## Decision

1. A new class, `amm_router`, for an AMM's own router. It ranks below
   `aggregator`, so an aggregator that routes through the router keeps its
   class. The ranking is `intent_settlement` > `aggregator` > `amm_router`
   > `account_abstraction` > `batch_utility`.
2. The labels above are added to `config/propamm_takers.ndjson`, with their
   evidence. As before, generic proxy names and unverified contracts are
   not listed.
3. `TakerLabels` holds the per-fill rule, so the same code classifies
   PropAMM and Uniswap fills.
4. `tembri propamm-uniswap-txs` writes three stages per day next to the
   `propamm-report` stages, without changing them: `uniswap_v3_txs`
   (envelopes), `uniswap_v3_payments` (payments to the builder and swap-log
   counts) and `uniswap_v3_in_fill_txs` (comparison swaps inside PropAMM
   fill transactions, which the comparison leaves out).
5. `tembri propamm-taker-cost` reports, per venue and class, on quiet
   single-swap fills: fills, notional, half-spread, builder payment and
   all-in cost (notional-weighted), overall, under the top size cut and by
   size band. It flags any fill whose removal alone moves its cell by more
   than 1 bp, and gives the cell without the flagged fills.
6. Single-swap means the only swap in its transaction: one fill on the
   venue and no other swap log. The earlier rule allowed several PropAMM
   fills in one transaction. The report shows both rules.

## Consequences

- The new labels move 226 PropAMM fills over the 30 days from the
  unlabelled classes to `aggregator`. The `takers` stage of
  `propamm-report` keeps the classes it was written with until a rerun.
- Under the strict single-swap rule, PropAMM quiet single-swap notional is
  $28.0M, against $69.1M under the earlier rule. Most PropAMM notional in
  transactions without an AMM swap carries several PropAMM fills.
- Quiet uses the ETH/USDT price 5 s before and 1 s after the block
  timestamp, each at most 4 s old; otherwise the fill's quiet status is
  undecided and it is left out.
