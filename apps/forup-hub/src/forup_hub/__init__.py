"""Lightweight app index Web UX for deployed `forup` Cloud Run services."""

from forup_hub.web import create_server, load_apps, render_index_html, serve

__all__ = ["create_server", "load_apps", "render_index_html", "serve"]
