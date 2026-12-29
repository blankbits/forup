"""Read-only market data loader with hard 2025 lockbox and causality checks.

Loads strictly partitioned Parquet files emitted by `apps/signals`, `apps/derived-market-data`,
and `apps/massive-ingest`:
- `signals/level_touches/v={v}/...`
- `signals/features/level_touches_nbbo/v={v}/...` (optional join on `event_id`)
- `massive/silver/us_stocks_sip/quotes_v1/...` (RTH-only when `rth_quotes_only=True`)
- `derived/benchmarks/ew_{universe}_1s/...`
- `derived/bars/trades_1s/...` (on-demand exit fallback only)
"""

from __future__ import annotations

import bisect
import datetime as dt
import math
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
from forup_lake.calendar import SessionBounds, session_bounds, trading_days_in_range
from forup_lake.duckdb_utils import configure_duckdb_from_config, settled_bar_exprs
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import (
    dataset_rel_path,
    ew_benchmark_rel_path,
    level_touches_rel_path,
    nbbo_features_rel_path,
    trades_1s_rel_path,
)
from forup_lake.storage import StorageBackend, stage_local_input

from backtest_engine.config import EngineConfig
from backtest_engine.lockbox import (
    LockboxAuthorization,
    LockboxViolationError,
    assert_dates_allowed,
)


class CausalityViolationError(RuntimeError):
    """Raised when an input feature row violates `timestamp <= signal_ts_ns` causality."""


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection,
    config: EngineConfig,
    temp_dir: Path,
) -> None:
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _is_finite_positive(val: float | None) -> bool:
    return val is not None and math.isfinite(val) and val > 0.0


@dataclass(frozen=True)
class QuoteSnapshot:
    """Single 1-second right-closed NBBO snapshot from `quotes_v1`."""

    bucket_end_ts: int
    last_sip_timestamp: int | None
    bid_price: float | None
    ask_price: float | None
    bid_size: int | None
    ask_size: int | None
    is_locked: bool
    is_valid_nbbo: bool = True

    def is_clean(self, *, reject_locked_or_crossed: bool = True) -> bool:
        """Return True if bid/ask are finite, positive, and uncrossed/unlocked."""
        if not self.is_valid_nbbo:
            return False
        if not (_is_finite_positive(self.bid_price) and _is_finite_positive(self.ask_price)):
            return False
        assert self.bid_price is not None and self.ask_price is not None
        if reject_locked_or_crossed:
            if self.is_locked or self.ask_price <= self.bid_price:
                return False
        elif self.ask_price < self.bid_price:
            return False
        return True

    def mid_price(self) -> float | None:
        if not (_is_finite_positive(self.bid_price) and _is_finite_positive(self.ask_price)):
            return None
        assert self.bid_price is not None and self.ask_price is not None
        return (self.bid_price + self.ask_price) / 2.0

    def spread_bps(self) -> float | None:
        mid = self.mid_price()
        if mid is None or mid <= 0.0:
            return None
        assert self.bid_price is not None and self.ask_price is not None
        return ((self.ask_price - self.bid_price) / mid) * 10_000.0

    def age_s(self, target_ts_ns: int) -> float:
        ref_ts = (
            int(self.last_sip_timestamp)
            if self.last_sip_timestamp is not None
            else int(self.bucket_end_ts)
        )
        return max(0.0, (int(target_ts_ns) - ref_ts) / 1_000_000_000.0)


@dataclass
class DayQuotes:
    """In-memory sparse 1s NBBO quotes keyed by uppercase ticker for one trading day."""

    trading_date: dt.date
    rth_open_ts_ns: int
    rth_close_ts_ns: int
    rth_only: bool
    _quotes: dict[str, list[QuoteSnapshot]] = field(default_factory=dict)
    _timestamps: dict[str, list[int]] = field(default_factory=dict)

    @classmethod
    def from_ticker_map(
        cls,
        trading_date: dt.date,
        session: SessionBounds,
        quotes_by_ticker: dict[str, list[QuoteSnapshot]],
        *,
        rth_only: bool = True,
    ) -> DayQuotes:
        clean_quotes: dict[str, list[QuoteSnapshot]] = {}
        clean_ts: dict[str, list[int]] = {}
        for ticker, snaps in quotes_by_ticker.items():
            key = ticker.upper()
            ordered = sorted(snaps, key=lambda q: int(q.bucket_end_ts))
            if rth_only:
                ordered = [
                    q
                    for q in ordered
                    if session.rth_open_ts_ns < int(q.bucket_end_ts) <= session.rth_close_ts_ns
                ]
            if ordered:
                clean_quotes[key] = ordered
                clean_ts[key] = [int(q.bucket_end_ts) for q in ordered]
        return cls(
            trading_date=trading_date,
            rth_open_ts_ns=session.rth_open_ts_ns,
            rth_close_ts_ns=session.rth_close_ts_ns,
            rth_only=rth_only,
            _quotes=clean_quotes,
            _timestamps=clean_ts,
        )

    def asof_quote(self, ticker: str, target_ts_ns: int) -> QuoteSnapshot | None:
        """Return latest RTH quote with `bucket_end_ts <= target_ts_ns`, or `None`."""
        key = ticker.upper()
        ts_list = self._timestamps.get(key)
        if not ts_list:
            return None
        idx = bisect.bisect_right(ts_list, int(target_ts_ns)) - 1
        if idx < 0:
            return None
        return self._quotes[key][idx]

    def next_clean_quote_after(
        self,
        ticker: str,
        after_ts_ns: int,
        max_ts_ns: int,
        *,
        reject_locked_or_crossed: bool = True,
    ) -> QuoteSnapshot | None:
        """Return earliest clean quote with `after_ts_ns < bucket_end_ts <= max_ts_ns`."""
        key = ticker.upper()
        ts_list = self._timestamps.get(key)
        if not ts_list:
            return None
        snaps = self._quotes[key]
        idx = bisect.bisect_right(ts_list, int(after_ts_ns))
        upper = int(max_ts_ns)
        while idx < len(snaps):
            snap = snaps[idx]
            if int(snap.bucket_end_ts) > upper:
                break
            if snap.is_clean(reject_locked_or_crossed=reject_locked_or_crossed):
                return snap
            idx += 1
        return None


@dataclass(frozen=True)
class DayBenchmark:
    """Dense 1-second equal-weight universe return index for one trading session."""

    trading_date: dt.date
    session_duration_s: int
    ew_ret_1s: np.ndarray
    ew_index: np.ndarray
    ew_cum_log_ret: np.ndarray
    corrected_constituents: np.ndarray | None = None
    outlier_step_constituents: np.ndarray | None = None
    max_constituent_abs_ret_1s: np.ndarray | None = None

    def interval_return(self, entry_sec_since_open: int, exit_sec_since_open: int) -> float:
        """Return benchmark simple return over `[entry_sec, exit_sec]` (1-indexed seconds)."""
        if exit_sec_since_open <= entry_sec_since_open:
            return 0.0
        d = self.session_duration_s
        if d <= 0 or len(self.ew_cum_log_ret) == 0:
            return 0.0
        e_idx = max(0, min(d - 1, int(entry_sec_since_open) - 1))
        x_idx = max(0, min(d - 1, int(exit_sec_since_open) - 1))
        if x_idx <= e_idx:
            return 0.0
        log_diff = float(self.ew_cum_log_ret[x_idx] - self.ew_cum_log_ret[e_idx])
        return math.exp(log_diff) - 1.0

    def has_interval_anomaly(self, entry_sec_since_open: int, exit_sec_since_open: int) -> bool:
        """Return True if any constituent had a correction or outlier clamp in [entry, exit]."""
        d = self.session_duration_s
        if d <= 0:
            return False
        e_idx = max(0, min(d - 1, int(entry_sec_since_open) - 1))
        x_idx = max(e_idx, min(d - 1, int(exit_sec_since_open) - 1))
        if self.corrected_constituents is not None and len(self.corrected_constituents) > x_idx:
            if bool(np.any(self.corrected_constituents[e_idx : x_idx + 1] > 0)):
                return True
        if (
            self.outlier_step_constituents is not None
            and len(self.outlier_step_constituents) > x_idx
        ):
            if bool(np.any(self.outlier_step_constituents[e_idx : x_idx + 1] > 0)):
                return True
        return False


@dataclass
class DayTradesClose:
    """Fallback RTH `trades_1s` close lookup keyed by `composite_figi`."""

    trading_date: dt.date
    _secs: dict[str, list[int]] = field(default_factory=dict)
    _closes: dict[str, list[float]] = field(default_factory=dict)
    _corrected: dict[str, list[bool]] = field(default_factory=dict)

    def _is_corrected(self, composite_figi: str, idx: int) -> bool:
        flags = self._corrected.get(composite_figi)
        if not flags or idx >= len(flags):
            return False
        return bool(flags[idx])

    def asof_close(self, composite_figi: str, max_sec_since_open: int) -> tuple[int, float] | None:
        res = self.asof_close_with_flag(composite_figi, max_sec_since_open)
        return (res[0], res[1]) if res is not None else None

    def asof_close_with_flag(
        self, composite_figi: str, max_sec_since_open: int
    ) -> tuple[int, float, bool] | None:
        secs = self._secs.get(composite_figi)
        if not secs:
            return None
        idx = bisect.bisect_right(secs, int(max_sec_since_open)) - 1
        if idx < 0:
            return None
        return secs[idx], self._closes[composite_figi][idx], self._is_corrected(composite_figi, idx)

    def next_close_after(
        self, composite_figi: str, min_sec_since_open: int, max_sec_since_open: int
    ) -> tuple[int, float] | None:
        """Return earliest RTH `trades_1s` close with `min_sec <= sec <= max_sec`."""
        res = self.next_close_after_with_flag(
            composite_figi, min_sec_since_open, max_sec_since_open
        )
        return (res[0], res[1]) if res is not None else None

    def next_close_after_with_flag(
        self, composite_figi: str, min_sec_since_open: int, max_sec_since_open: int
    ) -> tuple[int, float, bool] | None:
        """Return `(sec, close, has_later_corrected_trade)` for earliest RTH close in range."""
        secs = self._secs.get(composite_figi)
        if not secs:
            return None
        idx = bisect.bisect_left(secs, int(min_sec_since_open))
        if idx >= len(secs) or secs[idx] > int(max_sec_since_open):
            return None
        return secs[idx], self._closes[composite_figi][idx], self._is_corrected(composite_figi, idx)


@dataclass(frozen=True)
class DaySlice:
    """Strictly causal strategy input slice for one trading day (`<= signal_ts_ns`)."""

    trading_date: dt.date
    session: SessionBounds
    candidates: tuple[dict[str, Any], ...]


class MarketDataLoader:
    """Enforces 2025 lockbox and causality checks on all lake reads."""

    def __init__(
        self,
        config: EngineConfig,
        massive_storage: StorageBackend,
        derived_storage: StorageBackend,
        signals_storage: StorageBackend | None = None,
        *,
        lockbox_auth: LockboxAuthorization | None = None,
        lockbox_audit_recorded: bool = False,
    ) -> None:
        self.config = config
        self.massive_storage = massive_storage
        self.derived_storage = derived_storage
        if signals_storage is None:
            raise ValueError(
                "MarketDataLoader requires explicit signals_storage (no derived_storage fallback)"
            )
        self.signals_storage = signals_storage
        self._lockbox_auth = lockbox_auth
        self._lockbox_audit_recorded = lockbox_audit_recorded

    def _guard_dates(self, dates: Sequence[dt.date]) -> None:
        uses_lockbox = assert_dates_allowed(
            dates,
            self._lockbox_auth,
            research_max_date=self.config.lockbox.research_max_date,
        )
        if uses_lockbox and not self._lockbox_audit_recorded:
            raise LockboxViolationError(
                "2025 OOS lockbox access requires recording an immutable audit entry "
                "in experiments/_ledger/lockbox_2025/ before reading any data."
            )

    def available_trading_days(
        self,
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[dt.date]:
        """Return XNYS trading days in `[start_date, end_date]` after lockbox validation."""
        days = trading_days_in_range(start_date, end_date)
        self._guard_dates(days)
        return days

    def _base_scratch(self) -> Path | None:
        return Path(self.config.storage.scratch_dir) if self.config.storage.scratch_dir else None

    def load_day_slice(
        self,
        trading_date: dt.date,
        *,
        include_nbbo: bool = True,
    ) -> DaySlice:
        """Load causal `level_touches` (optionally left-joined with `level_touches_nbbo`)."""
        self._guard_dates([trading_date])
        sess = session_bounds(trading_date)
        cand_rel = level_touches_rel_path(
            trading_date, version=self.config.universe.candidates_version
        )
        if not self.signals_storage.exists(cand_rel):
            raise FileNotFoundError(
                f"Missing level_touches for {trading_date.isoformat()}: "
                f"{self.signals_storage.uri_for(cand_rel)}"
            )

        nbbo_rel = nbbo_features_rel_path(
            trading_date, version=self.config.universe.nbbo_features_version
        )
        use_nbbo = include_nbbo and self.signals_storage.exists(nbbo_rel)

        with tempfile.TemporaryDirectory(prefix="be_cand_", dir=self._base_scratch()) as tmpdir:
            tmp = Path(tmpdir)
            cand_local = stage_local_input(self.signals_storage, cand_rel, tmp)
            nbbo_local = (
                stage_local_input(self.signals_storage, nbbo_rel, tmp) if use_nbbo else None
            )
            duck_tmp = tmp / "ducktmp"
            duck_tmp.mkdir(parents=True, exist_ok=True)

            con = duckdb.connect(database=":memory:")
            try:
                _configure_duckdb(con, self.config, duck_tmp)
                cand_sql = _quote_sql_str(str(cand_local))
                if nbbo_local is not None:
                    nbbo_sql = _quote_sql_str(str(nbbo_local))
                    nbbo_cols = {
                        str(r[0])
                        for r in con.execute(
                            f"DESCRIBE SELECT * FROM read_parquet({nbbo_sql})"
                        ).fetchall()
                    }
                    stale_sel = (
                        "n.is_stale_quote AS nbbo_is_stale_quote"
                        if "is_stale_quote" in nbbo_cols
                        else "NULL::BOOLEAN AS nbbo_is_stale_quote"
                    )
                    rel = con.sql(
                        f"""
                        SELECT
                            c.*,
                            n.quote_bucket_end_ts AS nbbo_quote_bucket_end_ts,
                            n.quote_last_sip_ts AS nbbo_quote_last_sip_ts,
                            n.quote_age_ms AS nbbo_quote_age_ms,
                            {stale_sel},
                            n.bid_price AS nbbo_bid_price,
                            n.ask_price AS nbbo_ask_price,
                            n.mid_price AS nbbo_mid_price,
                            n.bid_size AS nbbo_bid_size,
                            n.ask_size AS nbbo_ask_size,
                            n.spread_bps AS nbbo_spread_bps,
                            n.bid_ask_imbalance AS nbbo_bid_ask_imbalance,
                            n.trade_vs_mid_bps AS nbbo_trade_vs_mid_bps,
                            n.level_vs_mid_bps AS nbbo_level_vs_mid_bps,
                            n.quote_updates AS nbbo_quote_updates,
                            n.is_locked AS nbbo_is_locked
                        FROM read_parquet({cand_sql}) AS c
                        LEFT JOIN read_parquet({nbbo_sql}) AS n
                          ON c.event_id = n.event_id
                        ORDER BY c.signal_ts_ns, c.composite_figi, c.event_id
                        """
                    )
                else:
                    rel = con.sql(
                        f"""
                        SELECT *
                        FROM read_parquet({cand_sql})
                        ORDER BY signal_ts_ns, composite_figi, event_id
                        """
                    )
                cols = list(rel.columns)
                rows = [dict(zip(cols, r, strict=True)) for r in rel.fetchall()]
            finally:
                con.close()

        # Verify strict causality on attached NBBO snapshot timestamps.
        for rec in rows:
            q_ts = rec.get("nbbo_quote_bucket_end_ts")
            q_sip_ts = rec.get("nbbo_quote_last_sip_ts")
            q_age_ms = rec.get("nbbo_quote_age_ms")
            sig_ts = rec.get("signal_ts_ns")
            if q_ts is not None and sig_ts is not None and int(q_ts) > int(sig_ts):
                raise CausalityViolationError(
                    f"NBBO feature timestamp {q_ts} > signal_ts_ns {sig_ts} "
                    f"for event_id={rec.get('event_id')} on {trading_date.isoformat()}"
                )
            if q_sip_ts is not None and sig_ts is not None and int(q_sip_ts) > int(sig_ts):
                raise CausalityViolationError(
                    f"NBBO SIP timestamp {q_sip_ts} > signal_ts_ns {sig_ts} "
                    f"for event_id={rec.get('event_id')} on {trading_date.isoformat()}"
                )
            if q_age_ms is not None:
                age_f = float(q_age_ms)
                if not (math.isfinite(age_f) and age_f >= 0.0):
                    raise CausalityViolationError(
                        f"NBBO quote_age_ms {q_age_ms!r} is negative or non-finite "
                        f"for event_id={rec.get('event_id')} on {trading_date.isoformat()}"
                    )
            if sig_ts is not None:
                rec["signal_ts_ns"] = int(sig_ts)
            if q_ts is not None:
                rec["nbbo_quote_bucket_end_ts"] = int(q_ts)
            if q_sip_ts is not None:
                rec["nbbo_quote_last_sip_ts"] = int(q_sip_ts)

        return DaySlice(trading_date=trading_date, session=sess, candidates=tuple(rows))

    def load_day_quotes(
        self,
        trading_date: dt.date,
        tickers: Sequence[str] | None = None,
    ) -> DayQuotes:
        """Load sparse 1s NBBO `quotes_v1` restricted to RTH when configured."""
        self._guard_dates([trading_date])
        sess = session_bounds(trading_date)
        quotes_rel = dataset_rel_path(
            "massive.silver.quotes_v1",
            year=f"{trading_date.year:04d}",
            month=f"{trading_date.month:02d}",
            date=trading_date.isoformat(),
        )
        if not self.massive_storage.exists(quotes_rel):
            raise FileNotFoundError(
                f"Missing quotes_v1 for {trading_date.isoformat()}: "
                f"{self.massive_storage.uri_for(quotes_rel)}"
            )

        ticker_set = sorted({t.upper() for t in tickers if t}) if tickers is not None else None
        if tickers is not None and not ticker_set:
            return DayQuotes.from_ticker_map(
                trading_date, sess, {}, rth_only=self.config.execution.rth_quotes_only
            )

        with tempfile.TemporaryDirectory(prefix="be_q_", dir=self._base_scratch()) as tmpdir:
            tmp = Path(tmpdir)
            quotes_local = stage_local_input(self.massive_storage, quotes_rel, tmp)
            duck_tmp = tmp / "ducktmp"
            duck_tmp.mkdir(parents=True, exist_ok=True)

            con = duckdb.connect(database=":memory:")
            try:
                _configure_duckdb(con, self.config, duck_tmp)
                quotes_sql = _quote_sql_str(str(quotes_local))
                where_parts: list[str] = []
                if self.config.execution.rth_quotes_only:
                    where_parts.append(
                        f"q.bucket_end_ts > {sess.rth_open_ts_ns}::BIGINT "
                        f"AND q.bucket_end_ts <= {sess.rth_close_ts_ns}::BIGINT"
                    )
                if ticker_set is not None:
                    con.execute("CREATE TEMP TABLE req_tickers (ticker VARCHAR NOT NULL)")
                    con.execute(
                        "INSERT INTO req_tickers SELECT unnest(?::VARCHAR[])",
                        [ticker_set],
                    )
                    ticker_join = "SEMI JOIN req_tickers AS rt ON upper(q.ticker) = rt.ticker"
                else:
                    ticker_join = ""

                q_cols = {
                    str(r[0])
                    for r in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet({quotes_sql})"
                    ).fetchall()
                }
                valid_col_sql = (
                    "COALESCE(q.is_valid_nbbo, false)" if "is_valid_nbbo" in q_cols else "true"
                )
                where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
                sql = f"""
                    SELECT
                        upper(q.ticker) AS ticker,
                        q.bucket_end_ts::BIGINT AS bucket_end_ts,
                        q.last_sip_timestamp::BIGINT AS last_sip_timestamp,
                        q.bid_price::DOUBLE AS bid_price,
                        q.ask_price::DOUBLE AS ask_price,
                        q.bid_size,
                        q.ask_size,
                        COALESCE(q.is_locked, false) AS is_locked,
                        {valid_col_sql} AS is_valid_nbbo
                    FROM read_parquet({quotes_sql}) AS q
                    {ticker_join}
                    {where_sql}
                    ORDER BY upper(q.ticker), q.bucket_end_ts
                """
                by_ticker: dict[str, list[QuoteSnapshot]] = {}
                for (
                    tkr,
                    bucket_end_ts,
                    last_sip_ts,
                    bid_px,
                    ask_px,
                    bid_sz,
                    ask_sz,
                    is_locked,
                    is_valid_nbbo,
                ) in con.execute(sql).fetchall():
                    snap = QuoteSnapshot(
                        bucket_end_ts=int(bucket_end_ts),
                        last_sip_timestamp=(int(last_sip_ts) if last_sip_ts is not None else None),
                        bid_price=(float(bid_px) if bid_px is not None else None),
                        ask_price=(float(ask_px) if ask_px is not None else None),
                        bid_size=(int(bid_sz) if bid_sz is not None else None),
                        ask_size=(int(ask_sz) if ask_sz is not None else None),
                        is_locked=bool(is_locked),
                        is_valid_nbbo=bool(is_valid_nbbo),
                    )
                    by_ticker.setdefault(str(tkr), []).append(snap)
            finally:
                con.close()

        return DayQuotes.from_ticker_map(
            trading_date,
            sess,
            by_ticker,
            rth_only=self.config.execution.rth_quotes_only,
        )

    def load_day_benchmark(self, trading_date: dt.date) -> DayBenchmark:
        """Load dense 1-second equal-weight universe benchmark (`ew_sp500_1s`)."""
        self._guard_dates([trading_date])
        sess = session_bounds(trading_date)
        rel = ew_benchmark_rel_path(trading_date, universe_id=self.config.universe.universe_id)
        if not self.derived_storage.exists(rel):
            raise FileNotFoundError(
                f"Missing benchmark for {trading_date.isoformat()}: "
                f"{self.derived_storage.uri_for(rel)}"
            )

        with tempfile.TemporaryDirectory(prefix="be_bench_", dir=self._base_scratch()) as tmpdir:
            tmp = Path(tmpdir)
            local = stage_local_input(self.derived_storage, rel, tmp)
            duck_tmp = tmp / "ducktmp"
            duck_tmp.mkdir(parents=True, exist_ok=True)
            con = duckdb.connect(database=":memory:")
            try:
                _configure_duckdb(con, self.config, duck_tmp)
                bm_sql = _quote_sql_str(str(local))
                bm_cols = {
                    str(r[0])
                    for r in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet({bm_sql})"
                    ).fetchall()
                }
                has_audit = {
                    "corrected_constituents",
                    "outlier_step_constituents",
                    "max_constituent_abs_ret_1s",
                }.issubset(bm_cols)
                audit_sel = (
                    ", corrected_constituents::UINTEGER, "
                    "outlier_step_constituents::UINTEGER, "
                    "max_constituent_abs_ret_1s::DOUBLE"
                    if has_audit
                    else ""
                )
                rows = con.execute(
                    f"""
                    SELECT
                        sec_since_open::INTEGER,
                        ew_ret_1s::DOUBLE,
                        ew_index::DOUBLE,
                        ew_cum_log_ret::DOUBLE{audit_sel}
                    FROM read_parquet({bm_sql})
                    ORDER BY sec_since_open
                    """
                ).fetchall()
            finally:
                con.close()

        d = sess.session_duration_s
        ew_ret = np.zeros(d, dtype=np.float64)
        ew_idx = np.ones(d, dtype=np.float64)
        ew_cum_log = np.zeros(d, dtype=np.float64)
        seen = np.zeros(d, dtype=bool)
        corr_cnt = np.zeros(d, dtype=np.uint32) if has_audit else None
        out_cnt = np.zeros(d, dtype=np.uint32) if has_audit else None
        max_abs = np.zeros(d, dtype=np.float64) if has_audit else None
        for r in rows:
            sec, ret_v, idx_v, log_v = r[0], r[1], r[2], r[3]
            pos = int(sec) - 1
            if 0 <= pos < d:
                r_f = float(ret_v) if ret_v is not None else 0.0
                i_f = float(idx_v) if idx_v is not None else 1.0
                l_f = float(log_v) if log_v is not None else 0.0
                if not (math.isfinite(r_f) and math.isfinite(i_f) and math.isfinite(l_f)):
                    raise ValueError(
                        f"Non-finite benchmark value on {trading_date.isoformat()} "
                        f"at sec={sec}: ret={r_f!r}, index={i_f!r}, cum_log={l_f!r}"
                    )
                ew_ret[pos] = r_f
                ew_idx[pos] = i_f
                ew_cum_log[pos] = l_f
                seen[pos] = True
                if (
                    has_audit
                    and corr_cnt is not None
                    and out_cnt is not None
                    and max_abs is not None
                ):
                    corr_cnt[pos] = int(r[4]) if r[4] is not None else 0
                    out_cnt[pos] = int(r[5]) if r[5] is not None else 0
                    m_f = float(r[6]) if r[6] is not None else 0.0
                    max_abs[pos] = m_f if math.isfinite(m_f) else 0.0

        if not bool(seen.all()):
            missing_cnt = int((~seen).sum())
            raise ValueError(
                f"Incomplete benchmark on {trading_date.isoformat()}: "
                f"missing {missing_cnt}/{d} RTH seconds"
            )

        return DayBenchmark(
            trading_date=trading_date,
            session_duration_s=d,
            ew_ret_1s=ew_ret,
            ew_index=ew_idx,
            ew_cum_log_ret=ew_cum_log,
            corrected_constituents=corr_cnt,
            outlier_step_constituents=out_cnt,
            max_constituent_abs_ret_1s=max_abs,
        )

    def load_day_trades_close(
        self,
        trading_date: dt.date,
        figis: Sequence[str] | None = None,
    ) -> DayTradesClose | None:
        """Load RTH `trades_1s` closes on demand for last-resort exit fallback."""
        self._guard_dates([trading_date])
        rel = trades_1s_rel_path(trading_date)
        if not self.derived_storage.exists(rel):
            return None

        figi_list = sorted({f for f in figis if f}) if figis is not None else None
        if figis is not None and not figi_list:
            return DayTradesClose(trading_date=trading_date)

        with tempfile.TemporaryDirectory(prefix="be_t1s_", dir=self._base_scratch()) as tmpdir:
            tmp = Path(tmpdir)
            local = stage_local_input(self.derived_storage, rel, tmp)
            duck_tmp = tmp / "ducktmp"
            duck_tmp.mkdir(parents=True, exist_ok=True)
            con = duckdb.connect(database=":memory:")
            try:
                _configure_duckdb(con, self.config, duck_tmp)
                join_sql = ""
                if figi_list is not None:
                    con.execute("CREATE TEMP TABLE req_figis (composite_figi VARCHAR NOT NULL)")
                    con.execute(
                        "INSERT INTO req_figis SELECT unnest(?::VARCHAR[])",
                        [figi_list],
                    )
                    join_sql = "SEMI JOIN req_figis AS rf ON b.composite_figi = rf.composite_figi"
                bar_sql = _quote_sql_str(str(local))
                bar_cols = {
                    str(r[0])
                    for r in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet({bar_sql})"
                    ).fetchall()
                }
                corr_expr = (
                    "COALESCE(b.has_later_corrected_trade, false)"
                    if "has_later_corrected_trade" in bar_cols
                    else "false"
                )
                _sh, _sl, settled_close, _sv, _sdv = settled_bar_exprs(
                    con, bar_sql, table_alias="b"
                )
                rows = con.execute(
                    f"""
                    SELECT
                        b.composite_figi,
                        b.sec_since_open::INTEGER,
                        ({settled_close})::DOUBLE AS settled_close,
                        {corr_expr} AS has_later_corrected_trade
                    FROM read_parquet({bar_sql}) AS b
                    {join_sql}
                    WHERE b.is_rth = true
                      AND ({settled_close}) IS NOT NULL
                      AND isfinite({settled_close})
                      AND ({settled_close}) > 0
                    ORDER BY b.composite_figi, b.sec_since_open
                    """
                ).fetchall()
            finally:
                con.close()

        secs_map: dict[str, list[int]] = {}
        closes_map: dict[str, list[float]] = {}
        corrected_map: dict[str, list[bool]] = {}
        for figi, sec, close_px, has_corr in rows:
            key = str(figi)
            secs_map.setdefault(key, []).append(int(sec))
            closes_map.setdefault(key, []).append(float(close_px))
            corrected_map.setdefault(key, []).append(bool(has_corr))
        return DayTradesClose(
            trading_date=trading_date,
            _secs=secs_map,
            _closes=closes_map,
            _corrected=corrected_map,
        )
