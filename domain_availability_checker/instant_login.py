#!/usr/bin/env python3
"""Save an Instant browser session locally for the domain checker."""

from __future__ import annotations

import json
import os
from pathlib import Path

from playwright.sync_api import sync_playwright


STATE_PATH = Path.home() / ".instant-auth-state.json"
START_URL = "https://instantdomainsearch.com/bulk-domain-search"


def main() -> int:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=False)
        context = browser.new_context()
        page = context.new_page()
        page.goto(START_URL, wait_until="domcontentloaded")
        print("Sign in to Instant in the opened browser window.", flush=True)
        input("When the bulk search page is open after sign-in, return here and press Enter. ")

        if "auth.instant.ai" in page.url:
            browser.close()
            raise RuntimeError("Sign-in is not complete; storage state was not saved.")

        state = context.storage_state(indexed_db=True)
        if not state.get("cookies") and not state.get("origins"):
            browser.close()
            raise RuntimeError("No browser session data was found; storage state was not saved.")

        STATE_PATH.write_text(json.dumps(state), encoding="utf-8")
        if os.name != "nt":
            STATE_PATH.chmod(0o600)
        browser.close()

    print(f"Instant session saved locally to: {STATE_PATH}", flush=True)
    print("Treat this file like a password; do not commit or paste its contents.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
