"""Cloud Run entrypoint for the read-only `forup` Backtest Engine Ledger viewer."""

from __future__ import annotations

import os
import sys
from pathlib import Path

try:
    from backtest_engine.config import load_config
    from backtest_engine.web import serve
except ModuleNotFoundError:
    sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
    from backtest_engine.config import load_config
    from backtest_engine.web import serve


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    cfg = load_config()
    serve(host=host, port=port, derived_uri=cfg.storage.resolved_derived_uri(), parquet_config=cfg.parquet)


if __name__ == "__main__":
    main()
