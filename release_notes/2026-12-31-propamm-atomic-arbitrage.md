# PropAMM: atomic arbitrage in fill transactions

**Date:** 31 December 2026

## Added

- `tembri propamm-fill-flows` writes `fill_tx_flows.ndjson` per day: the
  ERC-20 transfers, WETH deposits and withdrawals, native ETH (from Xatu
  traces, reverted frames left out), AMM swap logs and base fee of every
  PropAMM fill transaction. Needs Xatu traces. Existing stages are
  unchanged.
- `tembri propamm-arbitrage` reports, over a period: the share of fills in
  transactions with an AMM leg; the split into AMM-leg, single-fill and
  multi-fill transactions; a token-flow test (own inventory, net gain or
  loss after builder payments, with native ETH); which leg of an
  ETH/dollar round trip is closer to Binance; the profit split into
  PropAMM half-spread, AMM-leg gain and builder payment; and AMM-leg
  notional and taker markout (after the pool fee) by pool, with one row
  over all marked legs.
- `tlm_classify::flows`: transfer and swap-log decoding, net flows of a set
  of addresses, USD valuation, and the AMM leg of a transaction.

See `adr/2026-12-31-propamm-atomic-arbitrage.md`.
