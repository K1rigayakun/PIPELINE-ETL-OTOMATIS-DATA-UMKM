"""Headless Playwright E2E verification script for UMKM Hybrid ETL Real-Time Dashboard."""

import glob
import os
import re
from pathlib import Path

from playwright.sync_api import Browser, Playwright, sync_playwright

SCREENSHOT_DIR = Path(__file__).resolve().parent / "screenshoot"
SCREENSHOT_DIR.mkdir(parents=True, exist_ok=True)

EMOJI_PATTERN = re.compile(
    "[\U0001F300-\U0001FAFF\u2600-\u26FF\u2700-\u27BF]",
    flags=re.UNICODE,
)


def _launch_browser(p: Playwright) -> Browser:
    candidates = [
        *sorted(glob.glob(r"M:\AI-Workspace\Caches\playwright\chromium-*\chrome-win64\chrome.exe"), reverse=True),
        *sorted(glob.glob(r"M:\AI-Workspace\Caches\playwright\chromium_headless_shell-*\chrome-headless-shell-win64\chrome-headless-shell.exe"), reverse=True),
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    ]
    for path in candidates:
        if os.path.exists(path):
            return p.chromium.launch(executable_path=path, headless=True)
    return p.chromium.launch(headless=True)


def main() -> None:
    console_errors: list[str] = []
    page_errors: list[str] = []

    with sync_playwright() as p:
        browser = _launch_browser(p)
        context = browser.new_context(viewport={"width": 1440, "height": 900})
        page = context.new_page()

        page.on("console", lambda msg: console_errors.append(msg.text) if msg.type == "error" else None)
        page.on("pageerror", lambda err: page_errors.append(str(err)))

        def assert_clean_text() -> None:
            txt = page.inner_text("body")
            emojis_found = EMOJI_PATTERN.findall(txt)
            assert not emojis_found, f"Emoji ditemukan pada UI: {emojis_found}"
            assert "\u2014" not in txt, "Em-dash ditemukan pada UI"
            assert "Michael" not in txt, "Nama Michael ditemukan pada UI"
            assert "Sandbox Mode" not in txt, "Label Sandbox Mode ditemukan pada UI"
            assert "PostgreSQL 16 + MongoDB 7 + Kafka ETL Monitor" not in txt, "Subtitle navbar masih muncul"

        page.goto("http://127.0.0.1:3000", wait_until="domcontentloaded", timeout=30000)
        page.wait_for_selector("text=Total UMKM Bersih (PostgreSQL)", timeout=20000)
        page.wait_for_selector("text=Top Provinsi UMKM", timeout=15000)
        page.wait_for_timeout(1200)
        assert_clean_text()

        # Screenshot 1: Overview Monitoring
        page.screenshot(path=str(SCREENSHOT_DIR / "01-overview-dashboard.png"), full_page=True)

        # Trigger live micro-batch from navbar CTA
        page.get_by_role("button", name="Picu Micro-Batch").click()
        page.wait_for_selector("text=selesai diproses", timeout=15000)
        page.wait_for_timeout(600)

        # Switch to Direktori UMKM & inspect first UMKM provenance row + pagination
        page.get_by_role("button", name="Direktori UMKM").click()
        page.wait_for_selector("text=Direktori Golden Record UMKM", timeout=10000)
        first_row = page.locator("tbody tr.cursor-pointer").first
        first_row.wait_for(state="visible", timeout=15000)
        first_row.click()
        page.wait_for_selector("text=Dokumen Provenance MongoDB", timeout=15000)
        page.wait_for_timeout(500)
        assert_clean_text()
        page.screenshot(path=str(SCREENSHOT_DIR / "02-umkm-directory-provenance.png"), full_page=True)

        # Switch to Orkestrator ETL, trigger cross-DB reconciliation & verify Backup ZIP endpoint
        page.get_by_role("button", name="Orkestrator ETL").click()
        page.wait_for_selector("text=Alur Orkestrasi Pipeline ETL Hibrida", timeout=10000)
        page.wait_for_selector("text=600 (Uji Skala)", timeout=10000)
        page.get_by_role("button", name="Jalankan Rekonsiliasi").click()
        page.wait_for_selector("text=CONSISTENT", timeout=15000)
        page.wait_for_timeout(500)
        assert_clean_text()
        page.screenshot(path=str(SCREENSHOT_DIR / "03-etl-orchestrator.png"), full_page=True)

        # Verify Backup ZIP download endpoint returns 200 application/zip
        zip_resp = page.request.get("http://127.0.0.1:8000/api/v1/export/backup")
        assert zip_resp.status == 200, f"Backup ZIP gagal: {zip_resp.status}"
        assert "application/zip" in zip_resp.headers.get("content-type", "")

        # Switch to Arsitektur
        page.get_by_role("button", name="Arsitektur").click()
        page.wait_for_selector("text=Matriks Pembagian Modul", timeout=10000)
        page.wait_for_timeout(500)
        assert_clean_text()
        page.screenshot(path=str(SCREENSHOT_DIR / "04-architecture-modules.png"), full_page=True)

        browser.close()

    assert not console_errors, f"Console errors detected: {console_errors}"
    assert not page_errors, f"Page errors detected: {page_errors}"
    print("PLAYWRIGHT E2E VERIFICATION PASSED: 0 console errors, 0 page errors, 0 emojis, 4 screenshots saved.")


if __name__ == "__main__":
    main()
