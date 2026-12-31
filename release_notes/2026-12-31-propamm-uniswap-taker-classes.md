# PropAMM: taker cost by class on PropAMMs and Uniswap v3

**Date:** 31 December 2026

## Added

- Taker class `amm_router`, ranked below `aggregator`. The per-fill rule is
  now `tlm_classify::TakerLabels`, shared by both venues.
- 18 reviewed labels in `config/propamm_takers.ndjson`: 8 Uniswap routers
  from Uniswap's published mainnet addresses and 10 aggregators checked on
  Sourcify.
- `tembri propamm-uniswap-txs` writes three day stages for the comparison
  pools: `uniswap_v3_txs`, `uniswap_v3_payments` and
  `uniswap_v3_in_fill_txs` (Uniswap swaps inside PropAMM fill transactions).
  Existing stages are unchanged.
- `tembri propamm-taker-cost` reports half-spread, builder payment and
  all-in cost by venue, taker class and size, for quiet single-swap fills.
  It shows a strict and a loose single-swap rule, and flags fills whose
  removal moves their cell's all-in cost by more than 1 bp.

## Changed

- PropAMM fills sent through the newly labelled aggregators move from the
  unlabelled classes to `aggregator`. The `takers` stage keeps its old
  classes until it is rerun.

See `adr/2026-12-26-propamm-uniswap-taker-classes.md`.
