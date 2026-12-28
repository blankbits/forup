"""Command-line interface for the `forup` refdata utility.

Examples:
    refdata build
    refdata members SP500 --date 2026-12-22
    refdata members SP500 --date 2026-12-22 --format tsv
    refdata export SP500 --date 2026-12-22 --out sp500_2026-12-22.tsv
    refdata status
    refdata serve --host 127.0.0.1 --port 8080
    refdata resolve-figi --source openfigi
    refdata validate SP500
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import sys
from pathlib import Path

from forup_lake.cli_utils import configure_logging, parse_iso_date
from forup_lake.paths import resolve_lake_uris

from refdata.build import build_refdata, default_seeds_root
from refdata.client import DEFAULT_EXPORT_COLUMNS, CoverageError, RefdataClient
from refdata.figi import resolve_universe_figis
from refdata.splits import SplitsValidationReport, sync_splits, validate_splits
from refdata.validate import validate_universe
from refdata.web import serve


def _resolve_refdata_uri(args: argparse.Namespace) -> str:
    return resolve_lake_uris(
        storage_uri=getattr(args, "storage_uri", None),
        refdata_uri=getattr(args, "refdata_uri", None),
    ).refdata_uri


def _resolve_massive_uri(args: argparse.Namespace) -> str:
    return resolve_lake_uris(
        storage_uri=getattr(args, "storage_uri", None),
        massive_uri=getattr(args, "massive_uri", None),
    ).massive_uri


def _parse_date(value: str) -> dt.date:
    try:
        return parse_iso_date(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got: {value}") from exc


def _parse_columns(value: str | None) -> list[str] | None:
    if value is None:
        return None
    cols = [part.strip() for part in value.split(",") if part.strip()]
    if not cols:
        raise argparse.ArgumentTypeError("Expected comma-separated column names")
    return cols


def _cmd_build(args: argparse.Namespace) -> int:
    try:
        refdata_uri = _resolve_refdata_uri(args)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    seeds_dir = Path(args.seeds_dir) if args.seeds_dir else None
    result = build_refdata(seeds_root=seeds_dir, storage_uri=refdata_uri)
    print(f"Built Silver Parquet: {result.parquet_uri}")
    print(f"Wrote manifest:       {result.manifest_uri}")
    for uid, st in sorted(result.universes.items()):
        pct = (
            (100.0 * st.figi_resolved_rows / st.figi_total_rows)
            if st.figi_total_rows
            else 0.0
        )
        print(
            f"  {uid}: coverage=[{st.coverage_start} .. {st.coverage_end}] "
            f"intervals={st.row_count} active={st.active_count} "
            f"symbols={st.distinct_symbols} "
            f"figi={st.figi_resolved_rows}/{st.figi_total_rows} ({pct:.1f}%)"
        )
    return 0


def _cmd_members(args: argparse.Namespace) -> int:
    try:
        meta = RefdataClient(_resolve_refdata_uri(args))
        if args.format == "tsv":
            tsv = meta.export_universe_tsv(
                args.universe,
                as_of=args.date,
                allow_out_of_coverage=args.allow_out_of_coverage,
            )
            sys.stdout.write(str(tsv))
            return 0
        values = meta.universe_members(
            args.universe,
            as_of=args.date,
            id_type=args.id_type,
            allow_out_of_coverage=args.allow_out_of_coverage,
            strict_figi=not args.allow_missing_figi,
        )
    except (CoverageError, KeyError, ValueError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.format == "json":
        print(json.dumps(values, indent=2))
    elif args.format == "csv":
        writer = csv.writer(sys.stdout)
        writer.writerow([args.id_type])
        for val in values:
            writer.writerow([val])
    else:
        for val in values:
            print(val)
    return 0


def _cmd_export(args: argparse.Namespace) -> int:
    try:
        meta = RefdataClient(_resolve_refdata_uri(args))
        result = meta.export_universe_tsv(
            args.universe,
            as_of=args.date,
            output_path=args.out,
            columns=args.columns,
            allow_out_of_coverage=args.allow_out_of_coverage,
        )
    except (CoverageError, KeyError, ValueError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.out is None:
        sys.stdout.write(str(result))
    else:
        print(f"Exported {args.universe.upper()} ({args.date.isoformat()}) TSV to {result}")
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    try:
        meta = RefdataClient(_resolve_refdata_uri(args))
        manifest = meta.manifest()
    except (FileNotFoundError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(f"Storage URI: {meta.storage_uri}")
    print(f"Built at:    {manifest.get('built_at_utc', 'unknown')}")
    universes = manifest.get("universes", {})
    for uid, info in sorted(universes.items()):
        total = int(info.get("figi_total_rows", 0))
        resolved = int(info.get("figi_resolved_rows", 0))
        pct = (100.0 * resolved / total) if total else 0.0
        print(
            f"  {uid}: [{info['coverage_start']} .. {info['coverage_end']}] "
            f"intervals={info['row_count']} active={info['active_count']} "
            f"distinct_symbols={info['distinct_symbols']} "
            f"figi={resolved}/{total} ({pct:.1f}%)"
        )
    splits_info = manifest.get("splits")
    if isinstance(splits_info, dict):
        print(
            f"  SPLITS: [{splits_info.get('min_execution_date')} .. "
            f"{splits_info.get('max_execution_date')}] "
            f"rows={splits_info.get('row_count', 0)} "
            f"figi_resolved={splits_info.get('figi_resolved_rows', 0)} "
            f"in_scope={splits_info.get('in_scope_rows', 0)}"
        )
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    try:
        serve(
            storage_uri=_resolve_refdata_uri(args),
            host=args.host,
            port=args.port,
        )
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


def _cmd_resolve_figi(args: argparse.Namespace) -> int:
    seeds_dir = Path(args.seeds_dir) if args.seeds_dir else default_seeds_root() / "sp500"
    summary = resolve_universe_figis(
        seed_dir=seeds_dir,
        source=args.source,
        resume=not args.no_resume,
        limit=args.limit,
        massive_uri=args.massive_uri,
    )
    pct = (100.0 * summary.resolved / summary.total_intervals) if summary.total_intervals else 0.0
    print(
        f"FIGI resolution complete ({args.source}): "
        f"{summary.resolved}/{summary.total_intervals} resolved ({pct:.1f}%), "
        f"unresolved={summary.unresolved}, "
        f"skipped_existing={summary.skipped_existing}"
    )
    print(f"Output: {summary.output_path}")
    if summary.unresolved_sample:
        print("Sample unresolved intervals:")
        for sym, vf, name in summary.unresolved_sample:
            print(f"  {sym:6s} {vf}  {name}")
    return 0


def _cmd_validate(args: argparse.Namespace) -> int:
    try:
        report = validate_universe(
            args.universe,
            storage_uri=_resolve_refdata_uri(args),
            massive_uri=_resolve_massive_uri(args),
            start_date=args.start,
            end_date=args.end,
            check_intraday=not args.no_intraday,
        )
    except (KeyError, FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(
            f"Validation {'PASSED' if report.ok else 'FAILED'} for {report.universe_id}: "
            f"calendar={report.calendar_symbol} [{report.calendar_start} .. {report.calendar_end}] "
            f"({report.trading_days} trading days)"
        )
        print(
            f"  intervals={report.intervals_checked} clean={report.clean_intervals} "
            f"errors={len(report.errors)} exceptions={len(report.exceptions)} "
            f"fetch_errors={len(report.fetch_errors)}"
        )
        if report.fetch_errors:
            print("Fetch errors:")
            for sym, err in sorted(report.fetch_errors.items()):
                print(f"  {sym:6s} {err}")
        if report.errors:
            print("Hard errors:")
            for item in report.errors:
                vt = item.valid_to or "ACTIVE"
                print(
                    f"  [{item.kind}] {item.symbol:6s} [{item.valid_from} .. {vt:10s}) "
                    f"{item.detail} ({item.name})"
                )
        if report.exceptions:
            print("Expected market exceptions:")
            for item in report.exceptions:
                vt = item.valid_to or "ACTIVE"
                print(
                    f"  [{item.kind}] {item.symbol:6s} [{item.valid_from} .. {vt:10s}) "
                    f"{item.detail} ({item.name})"
                )
    return 0 if report.ok else 1


def _print_splits_validation(report: SplitsValidationReport, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(report.to_dict(), indent=2))
        return
    print(
        f"Splits validation {'PASSED' if report.ok else 'ISSUES FOUND'} for {report.universe_id}: "
        f"bars=[{report.bar_start_date} .. {report.bar_end_date}] ({report.bar_days_scanned} days)"
    )
    print(
        f"  checked={report.splits_checked} verified={report.verified_count} "
        f"small_ratio={report.verified_small_ratio_count} "
        f"unverified_no_bars={report.unverified_no_bars_count} "
        f"mismatches={report.mismatch_count} "
        f"unexplained_jumps={len(report.unexplained_jumps)}"
    )
    if report.mismatches:
        print("Mismatches:")
        for item in report.mismatches:
            print(f"  [{item.kind}] {item.ticker:6s} {item.date} {item.detail}")
    if report.unexplained_jumps:
        print("Unexplained overnight jumps:")
        for item in report.unexplained_jumps[:30]:
            print(f"  [{item.kind}] {item.ticker:6s} {item.date} {item.detail}")


def _cmd_sync_splits(args: argparse.Namespace) -> int:
    try:
        res = sync_splits(
            storage_uri=_resolve_refdata_uri(args),
            massive_uri=_resolve_massive_uri(args),
            universe_id=args.universe,
            use_cached_bronze=True,
            validate_bars=not args.skip_validate,
            start_date=args.start,
            end_date=args.end,
        )
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(f"Bronze splits JSON:   {res.bronze_uri}")
    print(f"Silver splits table:  {res.silver_uri}")
    print(f"Updated manifest:     {res.manifest_uri}")
    print(
        f"  records={res.total_records} figi_resolved={res.figi_resolved_count} "
        f"in_scope={res.in_scope_count} sha256={res.bronze_sha256[:12]}"
    )
    if res.validation is not None:
        _print_splits_validation(res.validation, as_json=False)
        if res.validation.mismatch_count > 0:
            return 1
    return 0


def _cmd_validate_splits(args: argparse.Namespace) -> int:
    try:
        report = validate_splits(
            args.universe,
            storage_uri=_resolve_refdata_uri(args),
            massive_uri=_resolve_massive_uri(args),
            start_date=args.start,
            end_date=args.end,
        )
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    _print_splits_validation(report, as_json=(args.format == "json"))
    return 0 if report.mismatch_count == 0 else 1


def _add_storage_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--storage-uri",
        default=None,
        help="Lake root URI (local path or gs://<bucket>; resolves <root>/refdata).",
    )
    parser.add_argument(
        "--refdata-uri",
        default=None,
        help="Explicit refdata/ domain URI override (FORUP_REFDATA_URI).",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="refdata",
        description="Point-in-time refdata utility (DuckDB + ZSTD Parquet).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_build = sub.add_parser("build", help="Compile canonical seed CSVs into Silver Parquet.")
    p_build.add_argument("--seeds-dir", default=None, help="Root seeds directory.")
    _add_storage_args(p_build)
    p_build.set_defaults(func=_cmd_build)

    p_members = sub.add_parser("members", help="List universe constituents as of a date.")
    p_members.add_argument("universe", help="Universe ID (e.g. SP500).")
    p_members.add_argument("--date", type=_parse_date, required=True, help="As-of date YYYY-MM-DD.")
    p_members.add_argument(
        "--id-type", choices=["symbol", "figi"], default="symbol", help="Output identifier type."
    )
    p_members.add_argument(
        "--allow-out-of-coverage", action="store_true", help="Bypass coverage bounds check."
    )
    p_members.add_argument(
        "--allow-missing-figi",
        action="store_true",
        help="Omit constituents lacking a FIGI instead of failing.",
    )
    p_members.add_argument(
        "--format", choices=["text", "json", "csv", "tsv"], default="text", help="Output format."
    )
    _add_storage_args(p_members)
    p_members.set_defaults(func=_cmd_members)

    p_export = sub.add_parser(
        "export", help="Export universe constituents for a date as a structured TSV."
    )
    p_export.add_argument("universe", help="Universe ID (e.g. SP500).")
    p_export.add_argument("--date", type=_parse_date, required=True, help="As-of date YYYY-MM-DD.")
    p_export.add_argument("--out", default=None, help="Optional output TSV path (defaults stdout).")
    p_export.add_argument(
        "--columns",
        type=_parse_columns,
        default=None,
        help=f"Comma-separated columns (default: {','.join(DEFAULT_EXPORT_COLUMNS)}).",
    )
    p_export.add_argument(
        "--allow-out-of-coverage", action="store_true", help="Bypass coverage bounds check."
    )
    _add_storage_args(p_export)
    p_export.set_defaults(func=_cmd_export)

    p_status = sub.add_parser("status", help="Show compiled metadata manifest status.")
    _add_storage_args(p_status)
    p_status.set_defaults(func=_cmd_status)

    p_serve = sub.add_parser("serve", help="Run the HTTP web viewer for browsing universes.")
    p_serve.add_argument("--host", default="127.0.0.1", help="Bind host (default 127.0.0.1).")
    p_serve.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "8080") or "8080"),
        help="Bind port (default $PORT or 8080).",
    )
    _add_storage_args(p_serve)
    p_serve.set_defaults(func=_cmd_serve)

    p_figi = sub.add_parser("resolve-figi", help="Resolve missing FIGIs into memberships.csv.")
    p_figi.add_argument("--seeds-dir", default=None, help="Universe seed directory.")
    p_figi.add_argument(
        "--source", choices=["openfigi", "massive"], default="openfigi", help="FIGI data source."
    )
    p_figi.add_argument(
        "--massive-uri",
        default=None,
        help="Local path or gs:// URI for Massive root (used with --source massive offline).",
    )
    p_figi.add_argument(
        "--no-resume", action="store_true", help="Re-query all intervals from scratch."
    )
    p_figi.add_argument("--limit", type=int, default=None, help="Max intervals to query.")
    p_figi.set_defaults(func=_cmd_resolve_figi)

    p_val = sub.add_parser(
        "validate",
        help="Validate universe intervals offline against Silver day_aggs_v1 Parquet.",
    )
    p_val.add_argument("universe", help="Universe ID (e.g. SP500).")
    _add_storage_args(p_val)
    p_val.add_argument(
        "--massive-uri",
        default=None,
        help="Local path or gs:// URI for Massive root (silver/us_stocks_sip/day_aggs_v1).",
    )
    p_val.add_argument(
        "--start", type=_parse_date, default=None, help="Optional validation start date."
    )
    p_val.add_argument(
        "--end", type=_parse_date, default=None, help="Optional validation end date."
    )
    p_val.add_argument(
        "--no-intraday",
        action="store_true",
        help="Skip minute_aggs_v1 checks for short interior halts.",
    )
    p_val.add_argument(
        "--format", choices=["text", "json"], default="text", help="Output format."
    )
    p_val.set_defaults(func=_cmd_validate)

    p_sync_splits = sub.add_parser(
        "sync-splits",
        help=(
            "Compile Silver splits.parquet offline from massive/bronze/reference/splits.json "
            "and validate against day_aggs_v1."
        ),
    )
    p_sync_splits.add_argument(
        "--universe", default="SP500", help="Target universe (default SP500)."
    )
    _add_storage_args(p_sync_splits)
    p_sync_splits.add_argument(
        "--massive-uri",
        default=None,
        help="Local path or gs:// URI for Massive root (bronze/reference & silver/day_aggs_v1).",
    )
    p_sync_splits.add_argument(
        "--from-bronze",
        action="store_true",
        help="Deprecated no-op: sync-splits always compiles offline from Bronze splits.json.",
    )
    p_sync_splits.add_argument(
        "--skip-validate", action="store_true", help="Skip daily-bar jump validation."
    )
    p_sync_splits.add_argument(
        "--start", type=_parse_date, default=None, help="Bar check start date."
    )
    p_sync_splits.add_argument(
        "--end", type=_parse_date, default=None, help="Bar check end date."
    )
    p_sync_splits.set_defaults(func=_cmd_sync_splits)

    p_val_splits = sub.add_parser(
        "validate-splits",
        help="Validate published Silver splits.parquet against unadjusted day_aggs_v1 bars.",
    )
    p_val_splits.add_argument(
        "universe", nargs="?", default="SP500", help="Target universe (default SP500)."
    )
    _add_storage_args(p_val_splits)
    p_val_splits.add_argument(
        "--massive-uri",
        default=None,
        help="Local path or gs:// URI for Massive root.",
    )
    p_val_splits.add_argument(
        "--start", type=_parse_date, default=None, help="Bar check start date."
    )
    p_val_splits.add_argument(
        "--end", type=_parse_date, default=None, help="Bar check end date."
    )
    p_val_splits.add_argument(
        "--format", choices=["text", "json"], default="text", help="Output format."
    )
    p_val_splits.set_defaults(func=_cmd_validate_splits)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    configure_logging()
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
