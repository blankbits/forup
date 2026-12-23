"""Registry of Massive Flat File datasets, schemas, and Parquet sort orders.

Each dataset spec defines:
- Explicit DuckDB column types for known Massive CSV columns (keeping nanosecond
  timestamps as BIGINT, condition code lists lossless as VARCHAR, and compact
  integer types for exchange/tape/size/transaction fields).
- Optional `sampling_mode` (e.g. `"nbbo_1s"` for cleaned, causal right-closed
  1-second sparse NBBO snapshots on `us_stocks_sip/quotes_v1`).
- Sort keys inside each daily Parquet file (typically `(ticker, <timestamp>)`),
  enabling Parquet row-group min/max pruning for fast single-ticker queries while
  remaining sequential for full-market cross-sectional scans.
- `schema_version`, which can be bumped whenever conversion rules change so the
  manifest automatically triggers re-conversion.
"""

from __future__ import annotations

from dataclasses import dataclass, field

# Massive/Polygon SIP quote condition codes eligible for continuous NBBO snapshots:
# Regular (0), RegularTwoSidedOpen (1), Resume (16), FastTrading (17),
# SubPennyTrading (33), SIPGenerated (82), Locked_Market (85),
# Depth_On_Offer_Side (86), Depth_On_Bid_Side (87), Depth_On_Bid_And_Offer (88).
NBBO_VALID_QUOTE_CONDITIONS: tuple[str, ...] = (
    "0",
    "1",
    "16",
    "17",
    "33",
    "82",
    "85",
    "86",
    "87",
    "88",
)

NBBO_1S_OUTPUT_COLUMNS: tuple[str, ...] = (
    "ticker",
    "bucket_end_ts",
    "last_sip_timestamp",
    "bid_price",
    "bid_size",
    "ask_price",
    "ask_size",
    "bid_exchange",
    "ask_exchange",
    "tape",
    "quote_updates",
    "is_locked",
)


@dataclass(frozen=True)
class DatasetSpec:
    """Schema and layout specification for a Massive flat-file dataset."""

    name: str
    sort_columns: tuple[str, ...]
    column_types: dict[str, str] = field(default_factory=dict)
    ticker_column: str | None = "ticker"
    schema_version: int = 1
    sampling_mode: str | None = None

    @property
    def prefix(self) -> str:
        """S3 key prefix inside Massive's `flatfiles` bucket (no trailing slash)."""
        return self.name.strip("/")


STOCK_TRADES_COLUMNS: dict[str, str] = {
    "ticker": "VARCHAR",
    "conditions": "VARCHAR",
    "correction": "SMALLINT",
    "exchange": "SMALLINT",
    "id": "VARCHAR",
    "participant_timestamp": "BIGINT",
    "price": "DOUBLE",
    "sequence_number": "BIGINT",
    "sip_timestamp": "BIGINT",
    "size": "UINTEGER",
    "tape": "TINYINT",
    "trf_id": "SMALLINT",
    "trf_timestamp": "BIGINT",
}

STOCK_QUOTES_COLUMNS: dict[str, str] = {
    "ticker": "VARCHAR",
    "ask_exchange": "SMALLINT",
    "ask_price": "DOUBLE",
    "ask_size": "UINTEGER",
    "bid_exchange": "SMALLINT",
    "bid_price": "DOUBLE",
    "bid_size": "UINTEGER",
    "conditions": "VARCHAR",
    "indicators": "VARCHAR",
    "participant_timestamp": "BIGINT",
    "sequence_number": "BIGINT",
    "sip_timestamp": "BIGINT",
    "tape": "TINYINT",
    "trf_timestamp": "BIGINT",
}

STOCK_AGGS_COLUMNS: dict[str, str] = {
    "ticker": "VARCHAR",
    "volume": "BIGINT",
    "open": "DOUBLE",
    "close": "DOUBLE",
    "high": "DOUBLE",
    "low": "DOUBLE",
    "window_start": "BIGINT",
    "transactions": "UINTEGER",
}

OPTIONS_TRADES_COLUMNS: dict[str, str] = {
    "ticker": "VARCHAR",
    "conditions": "VARCHAR",
    "correction": "SMALLINT",
    "exchange": "SMALLINT",
    "price": "DOUBLE",
    "sip_timestamp": "BIGINT",
    "size": "UINTEGER",
}

OPTIONS_QUOTES_COLUMNS: dict[str, str] = {
    "ticker": "VARCHAR",
    "ask_exchange": "SMALLINT",
    "ask_price": "DOUBLE",
    "ask_size": "UINTEGER",
    "bid_exchange": "SMALLINT",
    "bid_price": "DOUBLE",
    "bid_size": "UINTEGER",
    "sequence_number": "BIGINT",
    "sip_timestamp": "BIGINT",
}

DATASET_REGISTRY: dict[str, DatasetSpec] = {
    "us_stocks_sip/trades_v1": DatasetSpec(
        name="us_stocks_sip/trades_v1",
        sort_columns=("ticker", "sip_timestamp", "sequence_number"),
        column_types=STOCK_TRADES_COLUMNS,
        schema_version=2,
    ),
    "us_stocks_sip/quotes_v1": DatasetSpec(
        name="us_stocks_sip/quotes_v1",
        sort_columns=("ticker", "bucket_end_ts"),
        column_types=STOCK_QUOTES_COLUMNS,
        schema_version=2,
        sampling_mode="nbbo_1s",
    ),
    "us_stocks_sip/minute_aggs_v1": DatasetSpec(
        name="us_stocks_sip/minute_aggs_v1",
        sort_columns=("ticker", "window_start"),
        column_types=STOCK_AGGS_COLUMNS,
        schema_version=2,
    ),
    "us_stocks_sip/day_aggs_v1": DatasetSpec(
        name="us_stocks_sip/day_aggs_v1",
        sort_columns=("ticker", "window_start"),
        column_types=STOCK_AGGS_COLUMNS,
        schema_version=2,
    ),
    "us_options_opra/trades_v1": DatasetSpec(
        name="us_options_opra/trades_v1",
        sort_columns=("ticker", "sip_timestamp"),
        column_types=OPTIONS_TRADES_COLUMNS,
    ),
    "us_options_opra/quotes_v1": DatasetSpec(
        name="us_options_opra/quotes_v1",
        sort_columns=("ticker", "sip_timestamp", "sequence_number"),
        column_types=OPTIONS_QUOTES_COLUMNS,
    ),
    "us_options_opra/minute_aggs_v1": DatasetSpec(
        name="us_options_opra/minute_aggs_v1",
        sort_columns=("ticker", "window_start"),
        column_types=STOCK_AGGS_COLUMNS,
    ),
    "us_options_opra/day_aggs_v1": DatasetSpec(
        name="us_options_opra/day_aggs_v1",
        sort_columns=("ticker", "window_start"),
        column_types=STOCK_AGGS_COLUMNS,
    ),
}


def get_dataset_spec(dataset_name: str) -> DatasetSpec:
    """Return the registered DatasetSpec, or a safe generic spec for custom prefixes."""
    normalized = dataset_name.strip("/")
    if normalized in DATASET_REGISTRY:
        return DATASET_REGISTRY[normalized]

    # Fallback for additional Massive datasets (e.g. futures, forex, crypto, indices).
    if "aggs" in normalized:
        return DatasetSpec(
            name=normalized,
            sort_columns=("ticker", "window_start"),
            column_types={"ticker": "VARCHAR", "window_start": "BIGINT"},
        )
    return DatasetSpec(
        name=normalized,
        sort_columns=("ticker", "sip_timestamp"),
        column_types={
            "ticker": "VARCHAR",
            "sip_timestamp": "BIGINT",
            "participant_timestamp": "BIGINT",
            "trf_timestamp": "BIGINT",
            "conditions": "VARCHAR",
        },
    )
