"""Tests for `forup_web` shared assets and CSS composition."""

from __future__ import annotations

from forup_web import compose_app_css, favicon_svg_bytes, theme_css_bytes


def test_shared_theme_and_favicon_assets() -> None:
    css = theme_css_bytes().decode("utf-8")
    assert "--bg-root: #070a0f;" in css
    assert "--accent-cyan: #38bdf8;" in css
    composed = compose_app_css(".app-shell { display: flex; }").decode("utf-8")
    assert composed.startswith(":root {")
    assert ".app-shell { display: flex; }" in composed

    fav = favicon_svg_bytes().decode("utf-8")
    assert "<svg" in fav
    assert "#38bdf8" in fav
