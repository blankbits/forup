"""Cloud Run entrypoint for the `forup` app index hub."""

from __future__ import annotations

import os
import sys
from pathlib import Path

try:
    from forup_hub.web import serve
except ModuleNotFoundError:
    sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
    from forup_hub.web import serve


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    serve(host=host, port=port)


if __name__ == "__main__":
    main()
