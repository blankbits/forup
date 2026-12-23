"""Cloud Run entrypoint for the `forup` Market Metadata web viewer."""

from __future__ import annotations

import os
import sys
from pathlib import Path

try:
    from market_metadata.web import serve
except ModuleNotFoundError:
    sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
    from market_metadata.web import serve


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    storage_uri = os.environ.get("FORUP_REFDATA_URI") or None
    serve(storage_uri=storage_uri, host=host, port=port)


if __name__ == "__main__":
    main()
