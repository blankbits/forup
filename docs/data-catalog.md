# `forup` Data Catalog

<!-- AUTO-GENERATED from packages/forup-lake/src/forup_lake/catalog/datasets.yaml. Do not edit by hand. -->

Regenerate with:

```bash
python3 -c "from pathlib import Path; from forup_lake.catalog import render_markdown_catalog; Path('docs/data-catalog.md').write_text(render_markdown_catalog())"
```

## Overview

All apps resolve `FORUP_STORAGE_URI` to the **lake root** (e.g., `gs://blankbits-forup-market-data` or `./data`).

| Dataset ID | Tier | Owner | Schema | Path Template | Grain | Causality |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `massive.bronze.reference.splits` | `raw` | `apps/massive-ingest` | `v=1` | `massive/bronze/reference/splits.json` | `vendor_envelope` | raw_vendor_snapshot |
| `massive.bronze.reference.tickers` | `raw` | `apps/massive-ingest` | `v=1` | `massive/bronze/reference/tickers.json` | `vendor_envelope` | raw_vendor_snapshot |
| `massive.silver.trades_v1` | `raw` | `apps/massive-ingest` | `v=2` | `massive/silver/us_stocks_sip/trades_v1/year={year}/month={month}/date={date}/data.parquet` | `(ticker, sip_timestamp, sequence_number, id)` | raw_sip_events |
| `massive.silver.quotes_v1` | `raw` | `apps/massive-ingest` | `v=4` | `massive/silver/us_stocks_sip/quotes_v1/year={year}/month={month}/date={date}/data.parquet` | `(ticker, bucket_end_ts)` | <= bucket_end_ts (causal right-closed 1s sparse NBBO snapshot with invalid-state tombstones) |
| `massive.silver.minute_aggs_v1` | `raw` | `apps/massive-ingest` | `v=2` | `massive/silver/us_stocks_sip/minute_aggs_v1/year={year}/month={month}/date={date}/data.parquet` | `(ticker, window_start)` | raw_sip_aggs |
| `massive.silver.day_aggs_v1` | `raw` | `apps/massive-ingest` | `v=2` | `massive/silver/us_stocks_sip/day_aggs_v1/year={year}/month={month}/date={date}/data.parquet` | `(ticker, window_start)` | raw_sip_aggs |
| `refdata.silver.universe_memberships` | `refdata` | `apps/refdata` | `v=1` | `refdata/silver/universe_memberships.parquet` | `(universe_id, ticker, valid_from)` | point_in_time_half_open |
| `refdata.silver.splits` | `refdata` | `apps/refdata` | `v=1` | `refdata/silver/splits.parquet` | `(composite_figi, execution_date)` | point_in_time_execution_date |
| `derived.bars.trades_1s` | `derived_core` | `apps/derived-market-data` | `v=3` | `derived/bars/trades_1s/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(composite_figi, bucket_end_ts)` | <= bucket_end_ts (hybrid live replay + settled overrides) |
| `derived.rollups.rth_daily_summary` | `derived_core` | `apps/derived-market-data` | `v=1` | `derived/rollups/rth_daily_summary/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(trading_date, composite_figi)` | end_of_day_settled |
| `derived.rollups.tod_10s_daily` | `derived_core` | `apps/derived-market-data` | `v=1` | `derived/rollups/tod_10s_daily/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(trading_date, composite_figi, bin_idx)` | end_of_day_settled |
| `derived.benchmarks.ew_sp500_1s` | `derived_core` | `apps/derived-market-data` | `v=1` | `derived/benchmarks/ew_sp500_1s/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(trading_date, bucket_end_ts)` | <= bucket_end_ts (zero backward backfill) |
| `derived.baselines.session_levels` | `derived_core` | `apps/derived-market-data` | `v=1` | `derived/baselines/session_levels/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(trading_date, composite_figi)` | strictly d < trading_date (PIT split-adjusted) |
| `signals.level_touches` | `signals` | `apps/signals` | `v=1 (schema v2)` | `signals/level_touches/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(event_id)` | <= signal_ts_ns (zero forward data) |
| `signals.features.level_touches_nbbo` | `signals` | `apps/signals` | `v=1` | `signals/features/level_touches_nbbo/v={version}/year={year}/month={month}/date={date}/data.parquet` | `(event_id)` | <= signal_ts_ns (backward ASOF quotes_v1) |
| `experiments.ledger_runs` | `experiments` | `apps/backtest-engine` | `v=1` | `experiments/_ledger/runs/{year}/{month}/{run_id}.json` | `(run_id)` | append_only_immutable |
| `experiments.lockbox_2025` | `experiments` | `apps/backtest-engine` | `v=1` | `experiments/_ledger/lockbox_2025/{run_id}.json` | `(run_id)` | append_only_immutable |
| `experiments.run_artifacts` | `experiments` | `apps/backtest-engine` | `v=1` | `experiments/runs/{run_id}/{filename}` | `(run_id, filename)` | append_only_immutable |
| `experiments.run_trades` | `experiments` | `apps/backtest-engine` | `v=1` | `experiments/runs/{run_id}/trades.parquet` | `(run_id, path_id, event_id, exit_label)  # path_id nullable in single-pass mode` | append_only_immutable |
| `experiments.run_daily_returns` | `experiments` | `apps/backtest-engine` | `v=1` | `experiments/runs/{run_id}/daily_returns.parquet` | `(run_id, trading_date)` | append_only_immutable |
| `experiments.run_cv_paths` | `experiments` | `apps/backtest-engine` | `v=1` | `experiments/runs/{run_id}/cv_paths.parquet` | `(run_id, path_id, trading_date)` | append_only_immutable |

## Dataset Details

### `massive.bronze.reference.splits`

Untouched Massive REST stock splits JSON envelope used by refdata to build refdata/silver/splits.parquet offline.

- **Path:** `massive/bronze/reference/splits.json`
- **Owner:** `apps/massive-ingest`
- **Tier:** `raw` | **Format:** `json` | **Version:** `v=1`
- **Partitioning:** `single_file` | **Grain:** `vendor_envelope`
- **Causality:** raw_vendor_snapshot
- **Upstream:** none

### `massive.bronze.reference.tickers`

Untouched Massive REST active and delisted tickers JSON envelope used as offline FIGI resolution fallback.

- **Path:** `massive/bronze/reference/tickers.json`
- **Owner:** `apps/massive-ingest`
- **Tier:** `raw` | **Format:** `json` | **Version:** `v=1`
- **Partitioning:** `single_file` | **Grain:** `vendor_envelope`
- **Causality:** raw_vendor_snapshot
- **Upstream:** none

### `massive.silver.trades_v1`

Sorted ZSTD Silver Parquet SIP trades from Massive S3 flat files.

- **Path:** `massive/silver/us_stocks_sip/trades_v1/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/massive-ingest`
- **Tier:** `raw` | **Format:** `parquet` | **Version:** `v=2`
- **Partitioning:** `year/month/date` | **Grain:** `(ticker, sip_timestamp, sequence_number, id)`
- **Causality:** raw_sip_events
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `ticker` | `VARCHAR` | Exchange ticker symbol as reported on trade date |
| `conditions` | `VARCHAR` | CTA/UTP condition codes |
| `correction` | `SMALLINT` | SIP correction indicator (0, 1, 7, 8, 10, 11, 12) |
| `exchange` | `SMALLINT` | Reporting exchange identifier |
| `id` | `VARCHAR` | Trade identifier |
| `participant_timestamp` | `BIGINT` | Nanosecond UTC participant timestamp |
| `price` | `DOUBLE` | Trade execution price |
| `sequence_number` | `BIGINT` | Exchange sequence number |
| `sip_timestamp` | `BIGINT` | Nanosecond UTC SIP timestamp |
| `size` | `UINTEGER` | Trade share size |
| `tape` | `TINYINT` | SIP tape identifier (1=A, 2=B, 3=C) |
| `trf_id` | `SMALLINT` | Trade reporting facility identifier |
| `trf_timestamp` | `BIGINT` | Nanosecond UTC TRF timestamp |

### `massive.silver.quotes_v1`

Sorted ZSTD Silver Parquet causal 1-second sparse NBBO snapshots derived from Massive S3 SIP quotes flat files; emits tombstone rows (is_valid_nbbo = false, NULL bid/ask fields) when the latest quote in a bucket is halted, crossed, one-sided, non-firm, or stub so prior quotes never carry forward.

- **Path:** `massive/silver/us_stocks_sip/quotes_v1/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/massive-ingest`
- **Tier:** `raw` | **Format:** `parquet` | **Version:** `v=4`
- **Partitioning:** `year/month/date` | **Grain:** `(ticker, bucket_end_ts)`
- **Causality:** <= bucket_end_ts (causal right-closed 1s sparse NBBO snapshot with invalid-state tombstones)
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `ticker` | `VARCHAR` | Exchange ticker symbol |
| `bucket_end_ts` | `BIGINT` | Right-closed 1s bucket end (UTC ns) |
| `last_sip_timestamp` | `BIGINT` | Latest quote SIP timestamp inside bucket (UTC ns) |
| `bid_price` | `DOUBLE` | National best bid price (NULL on tombstone rows) |
| `bid_size` | `UINTEGER` | National best bid size in round lots (NULL on tombstone rows) |
| `ask_price` | `DOUBLE` | National best ask price (NULL on tombstone rows) |
| `ask_size` | `UINTEGER` | National best ask size in round lots (NULL on tombstone rows) |
| `bid_exchange` | `SMALLINT` | National best bid exchange code (NULL on tombstone rows) |
| `ask_exchange` | `SMALLINT` | National best ask exchange code (NULL on tombstone rows) |
| `tape` | `TINYINT` | SIP tape identifier (1=A, 2=B, 3=C) |
| `quote_updates` | `UINTEGER` | Eligible quote updates in bucket |
| `is_locked` | `BOOLEAN` | True when bid_price == ask_price on a valid quote (false on tombstone rows; crossed quotes emit tombstones) |
| `is_valid_nbbo` | `BOOLEAN` | True when the latest SIP quote in the 1s bucket is a valid firm two-sided uncrossed NBBO; false for tombstone rows superseding prior quotes during halts/crosses/one-sided markets |

### `massive.silver.minute_aggs_v1`

Sorted ZSTD Silver Parquet 1-minute aggregates from Massive S3 flat files.

- **Path:** `massive/silver/us_stocks_sip/minute_aggs_v1/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/massive-ingest`
- **Tier:** `raw` | **Format:** `parquet` | **Version:** `v=2`
- **Partitioning:** `year/month/date` | **Grain:** `(ticker, window_start)`
- **Causality:** raw_sip_aggs
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `ticker` | `VARCHAR` | Exchange ticker symbol |
| `window_start` | `BIGINT` | Nanosecond UTC bar start timestamp |
| `open` | `DOUBLE` | Bar open price |
| `high` | `DOUBLE` | Bar high price |
| `low` | `DOUBLE` | Bar low price |
| `close` | `DOUBLE` | Bar close price |
| `volume` | `BIGINT` | Bar share volume |
| `transactions` | `UINTEGER` | Trade count inside bar |

### `massive.silver.day_aggs_v1`

Sorted ZSTD Silver Parquet daily aggregates used for split validation and charting.

- **Path:** `massive/silver/us_stocks_sip/day_aggs_v1/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/massive-ingest`
- **Tier:** `raw` | **Format:** `parquet` | **Version:** `v=2`
- **Partitioning:** `year/month/date` | **Grain:** `(ticker, window_start)`
- **Causality:** raw_sip_aggs
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `ticker` | `VARCHAR` | Exchange ticker symbol |
| `window_start` | `BIGINT` | Nanosecond UTC day start timestamp |
| `open` | `DOUBLE` | Session open price |
| `high` | `DOUBLE` | Session high price |
| `low` | `DOUBLE` | Session low price |
| `close` | `DOUBLE` | Session close price |
| `volume` | `BIGINT` | Session share volume |
| `transactions` | `UINTEGER` | Trade count inside session |

### `refdata.silver.universe_memberships`

Point-in-time universe constituent membership intervals keyed by composite_figi.

- **Path:** `refdata/silver/universe_memberships.parquet`
- **Owner:** `apps/refdata`
- **Tier:** `refdata` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `single_file` | **Grain:** `(universe_id, ticker, valid_from)`
- **Causality:** point_in_time_half_open
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `universe_id` | `VARCHAR` | Universe identifier (e.g. SP500) |
| `ticker` | `VARCHAR` | Active ticker symbol during interval |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `share_class_figi` | `VARCHAR` | OpenFIGI share-class identifier |
| `cik` | `VARCHAR` | SEC Central Index Key |
| `name` | `VARCHAR` | Security/company display name |
| `valid_from` | `DATE` | Inclusive interval start date |
| `valid_to` | `DATE` | Exclusive interval end date (NULL if still active) |

### `refdata.silver.splits`

Validated corporate stock splits with exact PIT price_factor and volume_factor adjustments.

- **Path:** `refdata/silver/splits.parquet`
- **Owner:** `apps/refdata`
- **Tier:** `refdata` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `single_file` | **Grain:** `(composite_figi, execution_date)`
- **Causality:** point_in_time_execution_date
- **Upstream:** `massive.bronze.reference.splits`, `massive.bronze.reference.tickers`, `massive.silver.day_aggs_v1`, `refdata.silver.universe_memberships`

| Column | Type | Description |
| :--- | :--- | :--- |
| `split_id` | `VARCHAR` | Deterministic split record identifier |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Ticker symbol at execution_date |
| `execution_date` | `DATE` | Split effective date |
| `split_from` | `DOUBLE` | Pre-split share ratio denominator |
| `split_to` | `DOUBLE` | Post-split share ratio numerator |
| `split_ratio` | `DOUBLE` | split_to / split_from ratio |
| `price_factor` | `DOUBLE` | Multiplicative PIT price adjustment factor |
| `volume_factor` | `DOUBLE` | Multiplicative PIT volume adjustment factor |
| `adjustment_type` | `VARCHAR` | forward_split, reverse_split, or stock_dividend |
| `vendor_historical_adjustment_factor` | `DOUBLE` | Vendor-reported historical adjustment factor retained strictly for audit/reconciliation |
| `figi_resolution_source` | `VARCHAR` | Source used to resolve composite_figi for the split record |
| `validation_status` | `VARCHAR` | Offline bar validation status |
| `observed_price_jump_ratio` | `DOUBLE` | Observed split-date price ratio from daily bars for reconciliation |
| `source` | `VARCHAR` | Source identifier (e.g. massive) |

### `derived.bars.trades_1s`

Cleaned, causal right-closed 1-second sparse trade bars scoped to PIT universe + warmup symbols.

- **Path:** `derived/bars/trades_1s/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/derived-market-data`
- **Tier:** `derived_core` | **Format:** `parquet` | **Version:** `v=3`
- **Partitioning:** `v/year/month/date` | **Grain:** `(composite_figi, bucket_end_ts)`
- **Causality:** <= bucket_end_ts (hybrid live replay + settled overrides)
- **Upstream:** `massive.silver.trades_v1`, `refdata.silver.universe_memberships`

| Column | Type | Description |
| :--- | :--- | :--- |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Active ticker symbol on trade date |
| `bucket_end_ts` | `BIGINT` | Right-closed 1s bucket end (UTC ns) |
| `sec_since_open` | `INTEGER` | Seconds elapsed since RTH open (1..session_duration_s) |
| `is_rth` | `BOOLEAN` | True if inside regular trading hours |
| `first_sip_offset_ns` | `UINTEGER` | First trade offset inside bucket (ns) |
| `last_sip_offset_ns` | `UINTEGER` | Last trade offset inside bucket (ns) |
| `open` | `DOUBLE` | Live-tape open price |
| `high` | `DOUBLE` | Live-tape high price |
| `low` | `DOUBLE` | Live-tape low price |
| `close` | `DOUBLE` | Live-tape close price |
| `volume` | `BIGINT` | Live timely share volume |
| `dollar_volume` | `DOUBLE` | Live timely dollar volume |
| `stale_volume` | `BIGINT` | Late/stale excluded share volume |
| `trade_count` | `UINTEGER` | Total eligible trade prints |
| `price_eligible_count` | `UINTEGER` | Price-setting trade prints |
| `odd_lot_volume` | `BIGINT` | Odd-lot share volume |
| `iso_volume` | `BIGINT` | ISO share volume |
| `has_opening_print` | `BOOLEAN` | True if bucket contains opening print |
| `has_closing_print` | `BOOLEAN` | True if bucket contains closing print |
| `settled_high_override` | `DOUBLE` | Populated only when has_later_corrected_trade is true |
| `settled_low_override` | `DOUBLE` | Populated only when has_later_corrected_trade is true |
| `settled_close_override` | `DOUBLE` | Populated only when has_later_corrected_trade is true |
| `settled_volume_override` | `BIGINT` | Populated only when has_later_corrected_trade is true |
| `settled_dollar_volume_override` | `DOUBLE` | Nullable sparse settled dollar volume override when has_later_corrected_trade is true |
| `has_later_corrected_trade` | `BOOLEAN` | True if bucket contains correction IN (1, 7, 8) |

### `derived.rollups.rth_daily_summary`

Lightweight settled RTH daily OHLCV rollup emitted alongside trades_1s for fast prior-td baselines.

- **Path:** `derived/rollups/rth_daily_summary/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/derived-market-data`
- **Tier:** `derived_core` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `v/year/month/date` | **Grain:** `(trading_date, composite_figi)`
- **Causality:** end_of_day_settled
- **Upstream:** `derived.bars.trades_1s`

| Column | Type | Description |
| :--- | :--- | :--- |
| `trading_date` | `DATE` | Session date |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Last active ticker symbol |
| `is_early_close` | `BOOLEAN` | True on NYSE early-close sessions |
| `settled_high` | `DOUBLE` | Settled RTH high |
| `settled_low` | `DOUBLE` | Settled RTH low |
| `settled_close` | `DOUBLE` | Settled RTH close |
| `settled_rth_volume` | `BIGINT` | Settled RTH share volume including official closing-auction prints (SUM(tod_10s_daily.settled_volume) == settled_rth_volume - settled_closing_auction_volume) |
| `settled_rth_dollar_volume` | `DOUBLE` | Settled RTH dollar volume including official closing-auction prints |
| `settled_closing_auction_volume` | `BIGINT` | Settled post-close official closing-auction share volume in (rth_close, rth_close + 900s] (already included in settled_rth_volume) |
| `settled_closing_auction_dollar_volume` | `DOUBLE` | Settled post-close official closing-auction dollar volume in (rth_close, rth_close + 900s] (already included in settled_rth_dollar_volume) |

### `derived.rollups.tod_10s_daily`

Sparse 10s RTH settled volume rollup enabling lossless on-demand TOD volume baseline scoring.

- **Path:** `derived/rollups/tod_10s_daily/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/derived-market-data`
- **Tier:** `derived_core` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `v/year/month/date` | **Grain:** `(trading_date, composite_figi, bin_idx)`
- **Causality:** end_of_day_settled
- **Upstream:** `derived.bars.trades_1s`

| Column | Type | Description |
| :--- | :--- | :--- |
| `trading_date` | `DATE` | Session date |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `bin_idx` | `SMALLINT` | Zero-based 10s RTH bin index |
| `settled_volume` | `BIGINT` | Settled share volume in bin |

### `derived.benchmarks.ew_sp500_1s`

Dense RTH 1-second causal intraday buy-and-hold equal-weight SP500 basket index built strictly from active PIT constituents.

- **Path:** `derived/benchmarks/ew_sp500_1s/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/derived-market-data`
- **Tier:** `derived_core` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `v/year/month/date` | **Grain:** `(trading_date, bucket_end_ts)`
- **Causality:** <= bucket_end_ts (zero backward backfill)
- **Upstream:** `derived.bars.trades_1s`, `refdata.silver.universe_memberships`

| Column | Type | Description |
| :--- | :--- | :--- |
| `trading_date` | `DATE` | Session date |
| `bucket_end_ts` | `BIGINT` | Right-closed 1s bucket end (UTC ns) |
| `sec_since_open` | `INTEGER` | Seconds elapsed since RTH open |
| `universe_constituents` | `UINTEGER` | Active PIT universe size |
| `active_constituents` | `UINTEGER` | Constituents with >=1 causal RTH print so far |
| `traded_constituents` | `UINTEGER` | Constituents printing in this second |
| `corrected_constituents` | `UINTEGER` | Constituents printing in this second with a later-corrected SIP print |
| `outlier_step_constituents` | `UINTEGER` | Constituents whose 1s print hit the self-healing symmetric [0.5x, 2.0x] outlier clamp |
| `max_constituent_abs_ret_1s` | `DOUBLE` | Maximum absolute constituent 1s step return observed in second |
| `ew_ret_1s` | `DOUBLE` | 1s simple return of the causal intraday buy-and-hold equal-weight basket: ew_index[t] / ew_index[t-1] - 1 |
| `ew_index` | `DOUBLE` | Cumulative intraday buy-and-hold basket level starting at 1.0 (fixed shares q_i = I_{s_i} / P_{i,s_i} on first RTH print) |
| `ew_cum_log_ret` | `DOUBLE` | Cumulative intraday log return: ln(ew_index) |
| `ew_dollar_volume_1s` | `DOUBLE` | Aggregate RTH constituent dollar volume in second (odd-lot inclusive) |

### `derived.baselines.session_levels`

Split-adjusted prior 1td/5td/20td/60td highs, lows, volume stats, and 20td range volatility normalizer.

- **Path:** `derived/baselines/session_levels/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/derived-market-data`
- **Tier:** `derived_core` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `v/year/month/date` | **Grain:** `(trading_date, composite_figi)`
- **Causality:** strictly d < trading_date (PIT split-adjusted)
- **Upstream:** `derived.rollups.rth_daily_summary`, `refdata.silver.universe_memberships`, `refdata.silver.splits`

| Column | Type | Description |
| :--- | :--- | :--- |
| `trading_date` | `DATE` | Target session date |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Active ticker symbol on target date |
| `rth_open_ts_ns` | `BIGINT` | RTH open UTC timestamp (ns) |
| `rth_close_ts_ns` | `BIGINT` | RTH close UTC timestamp (ns) |
| `session_duration_s` | `INTEGER` | RTH duration in seconds |
| `is_early_close` | `BOOLEAN` | True on NYSE early-close sessions |
| `history_td_count` | `SMALLINT` | Prior trading days available (max 60) |
| `calendar_td_available` | `SMALLINT` | Prior trading-day rollup/bar files available in window (up to max configured window) |
| `prev_close` | `DOUBLE` | Split-adjusted prior session close |
| `prev_rth_vol_1td` | `DOUBLE` | Split-adjusted prior 1td RTH share volume |
| `prev_rth_dollar_vol_1td` | `DOUBLE` | Prior 1td RTH dollar volume |
| `high_1td` | `DOUBLE` | Split-adjusted prior 1td high |
| `low_1td` | `DOUBLE` | Split-adjusted prior 1td low |
| `high_1td_date` | `DATE` | Date setting high_1td |
| `low_1td_date` | `DATE` | Date setting low_1td |
| `high_5td` | `DOUBLE` | Split-adjusted prior 5td high |
| `low_5td` | `DOUBLE` | Split-adjusted prior 5td low |
| `high_5td_date` | `DATE` | Date setting high_5td |
| `low_5td_date` | `DATE` | Date setting low_5td |
| `high_20td` | `DOUBLE` | Split-adjusted prior 20td high |
| `low_20td` | `DOUBLE` | Split-adjusted prior 20td low |
| `high_20td_date` | `DATE` | Date setting high_20td |
| `low_20td_date` | `DATE` | Date setting low_20td |
| `high_60td` | `DOUBLE` | Split-adjusted prior 60td high |
| `low_60td` | `DOUBLE` | Split-adjusted prior 60td low |
| `high_60td_date` | `DATE` | Date setting high_60td |
| `low_60td_date` | `DATE` | Date setting low_60td |
| `avg_rth_vol_5td` | `DOUBLE` | Mean full-session RTH share volume over prior 5td |
| `std_rth_vol_5td` | `DOUBLE` | Sample stddev of full-session RTH share volume over prior 5td |
| `avg_log_rth_vol_5td` | `DOUBLE` | Mean ln(1+volume) over prior 5 full-session td |
| `std_log_rth_vol_5td` | `DOUBLE` | Sample stddev of ln(1+volume) over prior 5 full-session td |
| `avg_rth_dollar_vol_5td` | `DOUBLE` | Mean full-session RTH dollar volume over prior 5td |
| `vol_sample_days_5td` | `SMALLINT` | Non-early-close full sessions contributing to 5td volume stats |
| `avg_rth_vol_20td` | `DOUBLE` | Mean full-session RTH share volume over prior 20td |
| `std_rth_vol_20td` | `DOUBLE` | Sample stddev of full-session RTH share volume over prior 20td |
| `avg_log_rth_vol_20td` | `DOUBLE` | Mean ln(1+volume) over prior 20 full-session td |
| `std_log_rth_vol_20td` | `DOUBLE` | Sample stddev of ln(1+volume) over prior 20 full-session td |
| `avg_rth_dollar_vol_20td` | `DOUBLE` | Mean full-session RTH dollar volume over prior 20td |
| `vol_sample_days_20td` | `SMALLINT` | Non-early-close full sessions contributing to 20td volume stats |
| `avg_rth_vol_60td` | `DOUBLE` | Mean full-session RTH share volume over prior 60td |
| `std_rth_vol_60td` | `DOUBLE` | Sample stddev of full-session RTH share volume over prior 60td |
| `avg_log_rth_vol_60td` | `DOUBLE` | Mean ln(1+volume) over prior 60 full-session td |
| `std_log_rth_vol_60td` | `DOUBLE` | Sample stddev of ln(1+volume) over prior 60 full-session td |
| `avg_rth_dollar_vol_60td` | `DOUBLE` | Mean full-session RTH dollar volume over prior 60td |
| `vol_sample_days_60td` | `SMALLINT` | Non-early-close full sessions contributing to 60td volume stats |
| `avg_range_pct_20td` | `DOUBLE` | Mean (high-low)/close over prior 20td |
| `split_adjusted_any` | `BOOLEAN` | True if any prior bar was split-adjusted |

### `signals.level_touches`

Structural first-touch events across 1td/5td/20td/60td highs/lows with dense clock-second volume & TOD z-scores.

- **Path:** `signals/level_touches/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/signals`
- **Tier:** `signals` | **Format:** `parquet` | **Version:** `v=1 (schema v2)`
- **Partitioning:** `v/year/month/date` | **Grain:** `(event_id)`
- **Causality:** <= signal_ts_ns (zero forward data)
- **Upstream:** `derived.bars.trades_1s`, `derived.baselines.session_levels`, `derived.rollups.tod_10s_daily`, `refdata.silver.splits`

| Column | Type | Description |
| :--- | :--- | :--- |
| `event_id` | `VARCHAR` | Unique ID (date:figi:bucket_end_ts:side) |
| `trading_date` | `DATE` | Session date |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Active ticker symbol |
| `signal_ts_ns` | `BIGINT` | Signal bucket end UTC timestamp (ns) |
| `sec_since_open` | `INTEGER` | Seconds elapsed since RTH open |
| `level_side` | `VARCHAR` | high or low |
| `approach_side` | `VARCHAR` | from_below, from_above, or gapped_beyond |
| `levels_touched` | `VARCHAR[]` | All lookback levels touched at signal second |
| `level_count_touched` | `TINYINT` | Number of lookback levels touched at signal second |
| `min_window_td` | `SMALLINT` | Narrowest lookback window touched |
| `max_window_td` | `SMALLINT` | Widest lookback window touched |
| `primary_level_price` | `DOUBLE` | Level price for widest window touched |
| `primary_level_date` | `DATE` | Session date that set primary_level_price |
| `primary_level_age_td` | `SMALLINT` | Trading-day age of primary_level_price |
| `touch_rank` | `SMALLINT` | Sequential touch rank within the symbol-day side |
| `episode_id` | `VARCHAR` | Cooldown episode identifier grouping nearby touches |
| `is_first_touch_max_window` | `BOOLEAN` | True if first touch of max_window_td in session |
| `trigger_open` | `DOUBLE` | Live-tape trigger bucket open |
| `trigger_high` | `DOUBLE` | Live-tape trigger bucket high |
| `trigger_low` | `DOUBLE` | Live-tape trigger bucket low |
| `trigger_close` | `DOUBLE` | Live-tape trigger bucket close |
| `trigger_vwap` | `DOUBLE` | Live-tape trigger bucket VWAP |
| `overshoot_bps` | `DOUBLE` | Price excursion beyond primary_level_price (bps) |
| `rth_open_price` | `DOUBLE` | Session RTH opening print price |
| `rth_open_sec_since_open` | `INTEGER` | Seconds since RTH open when rth_open_price printed |
| `prev_close` | `DOUBLE` | Split-adjusted prior session close |
| `overnight_gap_bps` | `DOUBLE` | Open minus prior close return (bps) |
| `intraday_high_so_far` | `DOUBLE` | Running RTH high through signal second |
| `intraday_low_so_far` | `DOUBLE` | Running RTH low through signal second |
| `session_vwap_so_far` | `DOUBLE` | Running RTH session VWAP through signal second |
| `dist_from_vwap_bps` | `DOUBLE` | Trigger close minus running session VWAP (bps) |
| `avg_range_pct_20td` | `DOUBLE` | Mean (high-low)/close over prior 20td |
| `vol_10s` | `BIGINT` | Trailing 10s dense clock-second volume |
| `vol_60s` | `BIGINT` | Trailing 60s dense clock-second volume |
| `vol_300s` | `BIGINT` | Trailing 300s dense clock-second volume |
| `cum_vol` | `BIGINT` | Cumulative RTH volume through signal second |
| `dollar_vol_60s` | `DOUBLE` | Trailing 60s dense clock-second dollar volume |
| `cum_dollar_vol` | `DOUBLE` | Cumulative RTH dollar volume through signal second |
| `trade_count_10s` | `UINTEGER` | Trailing 10s eligible trade count |
| `trade_count_60s` | `UINTEGER` | Trailing 60s eligible trade count |
| `iso_vol_frac_60s` | `DOUBLE` | Trailing 60s ISO volume fraction |
| `odd_lot_vol_frac_60s` | `DOUBLE` | Trailing 60s odd-lot volume fraction |
| `vol_z_10s_5td` | `DOUBLE` | 5td TOD log-volume z-score over trailing 10s |
| `vol_rz_10s_5td` | `DOUBLE` | 5td TOD robust log-volume z-score over trailing 10s |
| `vol_z_60s_5td` | `DOUBLE` | 5td TOD log-volume z-score over trailing 60s |
| `vol_rz_60s_5td` | `DOUBLE` | 5td TOD robust log-volume z-score over trailing 60s |
| `vol_z_300s_5td` | `DOUBLE` | 5td TOD log-volume z-score over trailing 300s |
| `vol_rz_300s_5td` | `DOUBLE` | 5td TOD robust log-volume z-score over trailing 300s |
| `cum_vol_z_5td` | `DOUBLE` | 5td TOD cumulative log-volume z-score |
| `cum_vol_rz_5td` | `DOUBLE` | 5td TOD robust cumulative log-volume z-score |
| `vol_z_10s_20td` | `DOUBLE` | 20td TOD log-volume z-score over trailing 10s |
| `vol_rz_10s_20td` | `DOUBLE` | 20td TOD robust log-volume z-score over trailing 10s |
| `vol_z_60s_20td` | `DOUBLE` | 20td TOD log-volume z-score over trailing 60s |
| `vol_rz_60s_20td` | `DOUBLE` | 20td TOD robust log-volume z-score over trailing 60s |
| `vol_z_300s_20td` | `DOUBLE` | 20td TOD log-volume z-score over trailing 300s |
| `vol_rz_300s_20td` | `DOUBLE` | 20td TOD robust log-volume z-score over trailing 300s |
| `cum_vol_z_20td` | `DOUBLE` | 20td TOD cumulative log-volume z-score |
| `cum_vol_rz_20td` | `DOUBLE` | 20td TOD robust cumulative log-volume z-score |
| `vol_z_10s_60td` | `DOUBLE` | 60td TOD log-volume z-score over trailing 10s |
| `vol_rz_10s_60td` | `DOUBLE` | 60td TOD robust log-volume z-score over trailing 10s |
| `vol_z_60s_60td` | `DOUBLE` | 60td TOD log-volume z-score over trailing 60s |
| `vol_rz_60s_60td` | `DOUBLE` | 60td TOD robust log-volume z-score over trailing 60s |
| `vol_z_300s_60td` | `DOUBLE` | 60td TOD log-volume z-score over trailing 300s |
| `vol_rz_300s_60td` | `DOUBLE` | 60td TOD robust log-volume z-score over trailing 300s |
| `cum_vol_z_60td` | `DOUBLE` | 60td TOD cumulative log-volume z-score |
| `cum_vol_rz_60td` | `DOUBLE` | 60td TOD robust cumulative log-volume z-score |
| `rvol_60s_20td` | `DOUBLE` | Trailing 60s volume divided by 20td TOD mean |
| `cum_rvol_20td` | `DOUBLE` | Cumulative volume divided by 20td TOD mean |
| `local_burst_10s_vs_300s_z` | `DOUBLE` | Local 10s vs trailing 300s volume burst z-score |
| `local_burst_60s_vs_1800s_z` | `DOUBLE` | Local 60s vs trailing 1800s volume burst z-score |
| `local_burst_60s_ratio` | `DOUBLE` | Local 60s volume rate ratio vs baseline |
| `has_later_corrected_trade` | `BOOLEAN` | Sensitivity flag for later-corrected SIP print |
| `history_td_count` | `SMALLINT` | Prior trading days available (max 60) |
| `split_adjusted_any` | `BOOLEAN` | True if any prior bar was split-adjusted |

### `signals.features.level_touches_nbbo`

Causal NBBO microstructure snapshot attached to each level_touches event.

- **Path:** `signals/features/level_touches_nbbo/v={version}/year={year}/month={month}/date={date}/data.parquet`
- **Owner:** `apps/signals`
- **Tier:** `signals` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `v/year/month/date` | **Grain:** `(event_id)`
- **Causality:** <= signal_ts_ns (backward ASOF quotes_v1)
- **Upstream:** `signals.level_touches`, `massive.silver.quotes_v1`

| Column | Type | Description |
| :--- | :--- | :--- |
| `event_id` | `VARCHAR` | Joins 1-to-1 to level_touches.event_id |
| `trading_date` | `DATE` | Session date |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Active ticker symbol |
| `signal_ts_ns` | `BIGINT` | Signal UTC timestamp (ns) |
| `quote_bucket_end_ts` | `BIGINT` | Matched NBBO quote bucket end (UTC ns) |
| `quote_last_sip_ts` | `BIGINT` | Latest quote SIP timestamp inside bucket (UTC ns) |
| `quote_age_ms` | `DOUBLE` | Quote staleness relative to signal_ts_ns (ms) |
| `is_stale_quote` | `BOOLEAN` | True when quote_age_ms is null or exceeds max_nbbo_quote_age_ms (default 15000 ms) |
| `bid_price` | `DOUBLE` | Best bid price |
| `ask_price` | `DOUBLE` | Best ask price |
| `mid_price` | `DOUBLE` | Quote midpoint price |
| `bid_size` | `UINTEGER` | Best bid size (round lots) |
| `ask_size` | `UINTEGER` | Best ask size (round lots) |
| `spread_bps` | `DOUBLE` | Relative spread in basis points |
| `bid_ask_imbalance` | `DOUBLE` | (bid_size - ask_size) / (bid_size + ask_size) |
| `trade_vs_mid_bps` | `DOUBLE` | Trigger close minus quote midpoint (bps) |
| `level_vs_mid_bps` | `DOUBLE` | Primary level price minus quote midpoint (bps) |
| `quote_updates` | `UINTEGER` | Eligible quote updates in matched bucket |
| `is_locked` | `BOOLEAN` | True when bid_price == ask_price (locked quote; crossed quotes with bid_price > ask_price are excluded upstream) |

### `experiments.ledger_runs`

Immutable append-only experiment ledger record per backtest run.

- **Path:** `experiments/_ledger/runs/{year}/{month}/{run_id}.json`
- **Owner:** `apps/backtest-engine`
- **Tier:** `experiments` | **Format:** `json` | **Version:** `v=1`
- **Partitioning:** `year/month/run_id` | **Grain:** `(run_id)`
- **Causality:** append_only_immutable
- **Upstream:** none

### `experiments.lockbox_2025`

Permanent audit log written whenever the single-use 2025 OOS lockbox is unlocked.

- **Path:** `experiments/_ledger/lockbox_2025/{run_id}.json`
- **Owner:** `apps/backtest-engine`
- **Tier:** `experiments` | **Format:** `json` | **Version:** `v=1`
- **Partitioning:** `run_id` | **Grain:** `(run_id)`
- **Causality:** append_only_immutable
- **Upstream:** none

### `experiments.run_artifacts`

Per-run backtest report JSON and ZSTD Parquet artifacts (trades, daily_returns, cv_paths).

- **Path:** `experiments/runs/{run_id}/{filename}`
- **Owner:** `apps/backtest-engine`
- **Tier:** `experiments` | **Format:** `mixed` | **Version:** `v=1`
- **Partitioning:** `run_id` | **Grain:** `(run_id, filename)`
- **Causality:** append_only_immutable
- **Upstream:** none

### `experiments.run_trades`

Per-run simulated trade log (ZSTD Parquet V2).

- **Path:** `experiments/runs/{run_id}/trades.parquet`
- **Owner:** `apps/backtest-engine`
- **Tier:** `experiments` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `run_id` | **Grain:** `(run_id, path_id, event_id, exit_label)  # path_id nullable in single-pass mode`
- **Causality:** append_only_immutable
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `event_id` | `VARCHAR` | Unique candidate/event identifier |
| `trading_date` | `DATE` | Session date |
| `composite_figi` | `VARCHAR` | Canonical OpenFIGI composite identifier |
| `ticker` | `VARCHAR` | Active ticker symbol |
| `side` | `TINYINT` | Trade direction (+1 long, -1 short) |
| `exit_label` | `VARCHAR` | Exit rule/horizon label |
| `signal_ts_ns` | `BIGINT` | Signal UTC timestamp (ns) |
| `entry_ts_ns` | `BIGINT` | Entry execution UTC timestamp (ns) |
| `exit_ts_ns` | `BIGINT` | Exit execution UTC timestamp (ns) |
| `entry_sec_since_open` | `INTEGER` | Entry seconds since RTH open |
| `exit_sec_since_open` | `INTEGER` | Exit seconds since RTH open |
| `holding_s` | `DOUBLE` | Holding duration (seconds) |
| `entry_price` | `DOUBLE` | Simulated entry execution price |
| `exit_price` | `DOUBLE` | Simulated exit execution price |
| `entry_spread_bps` | `DOUBLE` | Entry NBBO spread (bps, nullable) |
| `entry_quote_age_s` | `DOUBLE` | Entry NBBO quote age (s, nullable) |
| `exit_spread_bps` | `DOUBLE` | Exit NBBO spread (bps, nullable) |
| `exit_quote_age_s` | `DOUBLE` | Exit NBBO quote age (s, nullable) |
| `weight` | `DOUBLE` | Trade weight |
| `has_later_corrected_trade` | `BOOLEAN` | Later corrected trade flag |
| `exit_anomalies` | `VARCHAR` | Exit anomaly tags |
| `fee_bps` | `DOUBLE` | Applied fee assumption (bps) |
| `borrow_bps` | `DOUBLE` | Applied borrow assumption (bps) |
| `raw_ret` | `DOUBLE` | Raw net trade return |
| `ebta_drift_ret` | `DOUBLE` | Time-matched market drift return |
| `ebta_ret` | `DOUBLE` | Detrended EBTA trade return |
| `bench_interval_ret` | `DOUBLE` | EW benchmark interval return |
| `residual_ret` | `DOUBLE` | Benchmark-residual trade return |
| `path_id` | `INTEGER` | Optional CPCV path id (nullable) |
| `split_id` | `INTEGER` | Optional CV split id (nullable) |

### `experiments.run_daily_returns`

Per-run daily aggregated return series (ZSTD Parquet V2).

- **Path:** `experiments/runs/{run_id}/daily_returns.parquet`
- **Owner:** `apps/backtest-engine`
- **Tier:** `experiments` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `run_id` | **Grain:** `(run_id, trading_date)`
- **Causality:** append_only_immutable
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `trading_date` | `DATE` | Session date |
| `raw_tw` | `DOUBLE` | Trade-weighted raw daily return |
| `ebta_tw` | `DOUBLE` | Trade-weighted EBTA daily return |
| `residual_tw` | `DOUBLE` | Trade-weighted residual daily return |
| `raw_ew` | `DOUBLE` | Equal-weighted raw daily return |
| `ebta_ew` | `DOUBLE` | Equal-weighted EBTA daily return |
| `residual_ew` | `DOUBLE` | Equal-weighted residual daily return |
| `n_trades` | `INTEGER` | Trade count on session date |

### `experiments.run_cv_paths`

Optional per-run purged CV path daily returns (ZSTD Parquet V2).

- **Path:** `experiments/runs/{run_id}/cv_paths.parquet`
- **Owner:** `apps/backtest-engine`
- **Tier:** `experiments` | **Format:** `parquet` | **Version:** `v=1`
- **Partitioning:** `run_id` | **Grain:** `(run_id, path_id, trading_date)`
- **Causality:** append_only_immutable
- **Upstream:** none

| Column | Type | Description |
| :--- | :--- | :--- |
| `path_id` | `INTEGER` | CV path identifier |
| `strategy_id` | `VARCHAR` | Strategy identifier |
| `trading_date` | `DATE` | Session date |
| `block_idx` | `INTEGER` | CV block index |
| `split_id` | `INTEGER` | CV split identifier |
| `raw_ret` | `DOUBLE` | Trade-weighted raw return |
| `ebta_ret` | `DOUBLE` | Trade-weighted EBTA return |
| `residual_ret` | `DOUBLE` | Trade-weighted residual return |
| `raw_ew` | `DOUBLE` | Equal-weighted raw return |
| `ebta_ew` | `DOUBLE` | Equal-weighted EBTA return |
| `residual_ew` | `DOUBLE` | Equal-weighted residual return |
| `n_trades` | `INTEGER` | Trade count on session date |

