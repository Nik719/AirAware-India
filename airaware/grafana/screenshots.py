"""Capture README screenshots of the AirAware Grafana dashboard.

Uses the Microsoft Edge already installed on Windows (Playwright channel "msedge"), so no
browser download is needed:  pip install playwright  then  python grafana/screenshots.py
Writes PNGs to docs/screenshots/. Grafana login comes from GRAFANA_ADMIN_PASSWORD (default admin).
"""
from __future__ import annotations

import os
from pathlib import Path

from playwright.sync_api import sync_playwright

BASE = os.environ.get("GRAFANA_URL", "http://localhost:3000")
OUT = Path(__file__).resolve().parents[1] / "docs" / "screenshots"
DASH = f"{BASE}/d/airaware-india/airaware-india?orgId=1&from=now-90d&to=now&kiosk"


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    password = os.environ.get("GRAFANA_ADMIN_PASSWORD") or "admin"
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        # 1440 px wide: a typical laptop screen.
        ctx = browser.new_context(viewport={"width": 1440, "height": 900}, device_scale_factor=2)
        # Log in through the API so the context gets Grafana's session cookie.
        resp = ctx.request.post(f"{BASE}/login", data={"user": "admin", "password": password})
        if not resp.ok:
            raise SystemExit(f"Grafana login failed: HTTP {resp.status}")
        page = ctx.new_page()

        page.goto(DASH, wait_until="networkidle")
        page.wait_for_timeout(6000)  # let panels finish rendering
        page.screenshot(path=str(OUT / "dashboard-top.png"))
        # Full dashboard: grow the viewport to the page height so every panel is rendered.
        height = page.evaluate("document.querySelector('.react-grid-layout')?.scrollHeight || 2400")
        page.set_viewport_size({"width": 1440, "height": int(height) + 120})
        page.wait_for_timeout(6000)
        page.screenshot(path=str(OUT / "dashboard-full.png"), full_page=True)

        page.set_viewport_size({"width": 1440, "height": 900})
        page.goto(f"{BASE}/alerting/grafana/airaware-severe-aqi/view", wait_until="networkidle")
        page.wait_for_timeout(3000)
        page.screenshot(path=str(OUT / "alert-rule.png"))
        browser.close()
    for f in sorted(OUT.glob("*.png")):
        print(f, f.stat().st_size)


if __name__ == "__main__":
    main()
