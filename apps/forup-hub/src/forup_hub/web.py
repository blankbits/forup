"""Stdlib HTTP server rendering the `forup` app index at `forup-hub.cloud.run`."""

from __future__ import annotations

import argparse
import html
import json
import signal
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULT_CATALOG_PATH = PACKAGE_DIR / "apps.json"
STATIC_DIR = PACKAGE_DIR / "static"


def load_apps(catalog_path: Path | None = None) -> list[dict[str, str]]:
    """Load and validate the JSON catalog of deployed `forup` web apps."""
    path = catalog_path if catalog_path is not None else DEFAULT_CATALOG_PATH
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError(f"App catalog must be a JSON list: {path}")

    apps: list[dict[str, str]] = []
    for idx, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise ValueError(f"Catalog entry {idx} must be a JSON object")
        name = str(entry.get("name") or "").strip()
        url = str(entry.get("url") or "").strip()
        description = str(entry.get("description") or "").strip()
        if not name or not description:
            raise ValueError(f"Catalog entry {idx} requires non-empty 'name' and 'description'")
        if not (url.startswith("https://") or url.startswith("http://")):
            raise ValueError(f"Catalog entry {idx} URL must start with http:// or https://")
        apps.append({"name": name, "url": url, "description": description})
    return apps


def render_index_html(apps: list[dict[str, str]]) -> str:
    """Server-side render the two-column `forup` app index HTML."""
    rows_html = "\n".join(
        "                <tr>\n"
        '                  <td class="cell-app">'
        f'<a class="app-link" href="{html.escape(app["url"], quote=True)}">'
        f'{html.escape(app["name"])}</a></td>\n'
        f'                  <td class="cell-desc">{html.escape(app["description"])}</td>\n'
        "                </tr>"
        for app in apps
    )
    return f"""<!doctype html>
<html lang="en" class="dark">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>forup</title>
    <link rel="icon" type="image/svg+xml" href="/favicon.svg" />
    <link rel="stylesheet" href="/assets/app.css" />
  </head>
  <body>
    <div id="app" class="app-shell">
      <header class="top-bar">
        <div class="brand-mark">
          <span>FORUP</span>
        </div>
      </header>

      <main class="workspace-main">
        <section class="table-panel" aria-label="forup applications">
          <div class="table-scroll">
            <table class="data-table">
              <thead>
                <tr>
                  <th class="col-app">APP</th>
                  <th class="col-desc">DESCRIPTION</th>
                </tr>
              </thead>
              <tbody>
{rows_html}
              </tbody>
            </table>
          </div>
        </section>
      </main>
    </div>
  </body>
</html>
"""


def _make_handler(
    apps: list[dict[str, str]],
    css_bytes: bytes,
    favicon_bytes: bytes,
) -> type[BaseHTTPRequestHandler]:
    index_bytes = render_index_html(apps).encode("utf-8")
    apps_payload = json.dumps({"apps": apps}).encode("utf-8")
    health_payload = json.dumps(
        {"status": "ok", "service": "forup-hub", "app_count": len(apps)}
    ).encode("utf-8")

    class ForupHubHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status: HTTPStatus,
            body: bytes,
            content_type: str,
            *,
            cache_control: str = "no-store",
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache_control)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _send_error_json(self, status: HTTPStatus, message: str) -> None:
            payload = json.dumps({"error": message}).encode("utf-8")
            self._send_bytes(status, payload, "application/json; charset=utf-8")

        def _dispatch(self) -> None:
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                self._send_bytes(
                    HTTPStatus.OK,
                    index_bytes,
                    "text/html; charset=utf-8",
                    cache_control="no-store",
                )
            elif path in ("/favicon.svg", "/assets/favicon.svg"):
                self._send_bytes(
                    HTTPStatus.OK,
                    favicon_bytes,
                    "image/svg+xml",
                    cache_control="public, max-age=86400",
                )
            elif path == "/assets/app.css":
                self._send_bytes(
                    HTTPStatus.OK,
                    css_bytes,
                    "text/css; charset=utf-8",
                    cache_control="public, max-age=300",
                )
            elif path == "/api/apps":
                self._send_bytes(
                    HTTPStatus.OK,
                    apps_payload,
                    "application/json; charset=utf-8",
                    cache_control="no-store",
                )
            elif path == "/api/health":
                self._send_bytes(
                    HTTPStatus.OK,
                    health_payload,
                    "application/json; charset=utf-8",
                    cache_control="no-store",
                )
            else:
                self._send_error_json(HTTPStatus.NOT_FOUND, f"Not found: {path}")

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch()

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch()

        def _method_not_allowed(self) -> None:
            self._send_error_json(HTTPStatus.METHOD_NOT_ALLOWED, "Method not allowed")

        do_POST = _method_not_allowed  # noqa: N815
        do_PUT = _method_not_allowed  # noqa: N815
        do_DELETE = _method_not_allowed  # noqa: N815
        do_PATCH = _method_not_allowed  # noqa: N815

    return ForupHubHandler


def create_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    catalog_path: Path | None = None,
) -> ThreadingHTTPServer:
    """Create a `ThreadingHTTPServer` serving the `forup` app index."""
    apps = load_apps(catalog_path)
    css_bytes = (STATIC_DIR / "app.css").read_bytes()
    favicon_bytes = (STATIC_DIR / "favicon.svg").read_bytes()
    handler = _make_handler(apps, css_bytes, favicon_bytes)
    return ThreadingHTTPServer((host, port), handler)


def serve(
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    catalog_path: Path | None = None,
) -> None:
    """Run the `forup` hub HTTP server until interrupted."""
    server = create_server(host=host, port=port, catalog_path=catalog_path)
    bound_host, bound_port = server.server_address[:2]
    print(f"forup Hub listening at http://{bound_host}:{bound_port}", flush=True)

    if threading.current_thread() is threading.main_thread():

        def _handle_sigterm(signum: int, _frame: object) -> None:
            print(f"Received signal {signum}; shutting down gracefully", flush=True)
            threading.Thread(target=server.shutdown, daemon=True).start()

        signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Serve the forup app index Web UX.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="Bind port (default: 8080)")
    args = parser.parse_args(argv)
    serve(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
