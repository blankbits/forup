"""Unified `FORUP_STORAGE_URI` resolution and canonical lake path helpers."""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass
from typing import Any

from forup_lake.catalog import get_dataset, render_dataset_path

DEFAULT_LAKE_URI = "./data"
_FORBIDDEN_ROOT_SUFFIXES: tuple[str, ...] = (
    "/massive",
    "/refdata",
    "/derived",
    "/signals",
    "/experiments",
)


def normalize_lake_root_uri(raw_uri: str, *, env_name: str = "FORUP_STORAGE_URI") -> str:
    """Validate and normalize a lake root URI (rejecting subfolder suffixes)."""
    clean = str(raw_uri or "").strip().rstrip("/")
    if not clean:
        return DEFAULT_LAKE_URI
    for suffix in _FORBIDDEN_ROOT_SUFFIXES:
        if clean.endswith(suffix):
            suggested = clean[: -len(suffix)] or "./data"
            override = suffix.lstrip("/").upper()
            raise ValueError(
                f"{env_name} must point to the lake root (e.g. {suggested!r}), "
                f"not a subfolder ({clean!r}). Use FORUP_{override}_URI for a direct override."
            )
    return clean


@dataclass(frozen=True)
class LakeURIs:
    """Resolved lake root and domain URIs."""

    root_uri: str
    massive_uri: str
    refdata_uri: str
    derived_uri: str
    signals_uri: str
    experiments_uri: str


def resolve_lake_uris(
    storage_uri: str | None = None,
    *,
    massive_uri: str | None = None,
    refdata_uri: str | None = None,
    derived_uri: str | None = None,
    signals_uri: str | None = None,
    experiments_uri: str | None = None,
) -> LakeURIs:
    """Resolve lake root and domain URIs from arguments and environment variables.

    `FORUP_STORAGE_URI` ALWAYS denotes the lake root (`gs://<bucket>` or `./data`).
    Sub-domain overrides (`FORUP_MASSIVE_URI`, `FORUP_REFDATA_URI`, `FORUP_DERIVED_URI`,
    `FORUP_SIGNALS_URI`, `FORUP_EXPERIMENTS_URI`) take precedence when explicitly provided.
    """
    raw_root = (
        storage_uri
        if storage_uri is not None and str(storage_uri).strip()
        else os.environ.get("FORUP_STORAGE_URI", DEFAULT_LAKE_URI)
    )
    root = normalize_lake_root_uri(raw_root)

    def _pick(explicit: str | None, env_var: str, domain: str) -> str:
        if explicit is not None and str(explicit).strip():
            return str(explicit).strip().rstrip("/")
        env_val = os.environ.get(env_var, "").strip()
        if env_val:
            return env_val.rstrip("/")
        return f"{root}/{domain}"

    return LakeURIs(
        root_uri=root,
        massive_uri=_pick(massive_uri, "FORUP_MASSIVE_URI", "massive"),
        refdata_uri=_pick(refdata_uri, "FORUP_REFDATA_URI", "refdata"),
        derived_uri=_pick(derived_uri, "FORUP_DERIVED_URI", "derived"),
        signals_uri=_pick(signals_uri, "FORUP_SIGNALS_URI", "signals"),
        experiments_uri=_pick(experiments_uri, "FORUP_EXPERIMENTS_URI", "experiments"),
    )


def _date_kwargs(trading_date: dt.date) -> dict[str, str]:
    return {
        "year": f"{trading_date:%Y}",
        "month": f"{trading_date:%m}",
        "date": f"{trading_date:%Y-%m-%d}",
    }


def dataset_rel_path(
    dataset_id: str,
    trading_date: dt.date | None = None,
    *,
    version: int | None = None,
    lake_relative: bool = False,
    **kwargs: object,
) -> str:
    """Render any catalog dataset path without adding bespoke per-detector helpers."""
    params: dict[str, Any] = dict(kwargs)
    if trading_date is not None:
        params.update(_date_kwargs(trading_date))
    if version is not None:
        params["version"] = int(version)
    return render_dataset_path(dataset_id, lake_relative=lake_relative, **params)


def massive_bronze_rel_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"bronze/{clean}/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}.csv.gz"
    )


def massive_dataset_rel_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"silver/{clean}/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def massive_reference_splits_rel_path() -> str:
    return get_dataset("massive.bronze.reference.splits").rel_path_template


def massive_reference_tickers_rel_path() -> str:
    return get_dataset("massive.bronze.reference.tickers").rel_path_template


def refdata_memberships_rel_path() -> str:
    return get_dataset("refdata.silver.universe_memberships").rel_path_template


def refdata_splits_rel_path() -> str:
    return get_dataset("refdata.silver.splits").rel_path_template


def trades_1s_rel_path(trading_date: dt.date, *, version: int | None = None) -> str:
    return dataset_rel_path("derived.bars.trades_1s", trading_date, version=version)


def rth_daily_summary_rel_path(trading_date: dt.date, *, version: int | None = None) -> str:
    return dataset_rel_path("derived.rollups.rth_daily_summary", trading_date, version=version)


def tod_10s_daily_rel_path(trading_date: dt.date, *, version: int | None = None) -> str:
    return dataset_rel_path("derived.rollups.tod_10s_daily", trading_date, version=version)


def ew_benchmark_rel_path(
    trading_date: dt.date,
    *,
    universe_id: str = "SP500",
    version: int | None = None,
) -> str:
    uid = universe_id.strip().lower()
    if uid == "sp500":
        return dataset_rel_path("derived.benchmarks.ew_sp500_1s", trading_date, version=version)
    eff_ver = int(version) if version is not None else 1
    return (
        f"benchmarks/ew_{uid}_1s/v={eff_ver}/"
        f"year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def session_levels_rel_path(trading_date: dt.date, *, version: int | None = None) -> str:
    return dataset_rel_path("derived.baselines.session_levels", trading_date, version=version)


def level_touches_rel_path(trading_date: dt.date, *, version: int | None = None) -> str:
    return dataset_rel_path("signals.level_touches", trading_date, version=version)


def nbbo_features_rel_path(trading_date: dt.date, *, version: int | None = None) -> str:
    return dataset_rel_path("signals.features.level_touches_nbbo", trading_date, version=version)


def ledger_run_rel_path(run_id: str, created_at_utc: dt.datetime | str) -> str:
    ts = (
        created_at_utc
        if isinstance(created_at_utc, dt.datetime)
        else dt.datetime.fromisoformat(created_at_utc)
    )
    return render_dataset_path(
        "experiments.ledger_runs",
        year=f"{ts:%Y}",
        month=f"{ts:%m}",
        run_id=run_id,
    )


def ledger_lockbox_rel_path(run_id: str) -> str:
    return render_dataset_path("experiments.lockbox_2025", run_id=run_id)


def run_artifact_rel_path(run_id: str, filename: str) -> str:
    clean = filename.lstrip("/")
    return render_dataset_path("experiments.run_artifacts", run_id=run_id, filename=clean)
