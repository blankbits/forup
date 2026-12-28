# `forup-web` (`packages/forup-web`)

Zero-dependency shared web assets and HTTP server lifecycle helpers for `blankbits/forup`:

- **Canonical dark trading-desk CSS tokens & slim alert strip** (`src/forup_web/static/theme.css`) — includes shared `.forup-alert-strip` styles, imported directly by Node/Vite apps and prepended by `compose_app_css()` for Python apps with zero extra HTTP round-trips
- **Shared vanilla-JS connection alert strip helper** (`src/forup_web/static/alert_strip.js`) — prepended by `compose_app_js()` for Python web apps (`window.ForupAlertStrip`)
- **Canonical shared SVG favicon** (`src/forup_web/static/favicon.svg`)
- **Graceful `SIGTERM`/`SIGINT` server shutdown & HTTP response helpers** (`forup_web.server`)
