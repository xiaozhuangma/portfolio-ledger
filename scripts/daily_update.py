#!/usr/bin/env python3
"""Standalone daily market sync, benchmark export & snapshot script (usable by cron or GitHub Actions)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

from backend import market_service, store


def write_benchmarks_js(start_date: str) -> dict:
    bm = market_service.fetch_benchmarks(start_date=start_date)
    out_path = ROOT_DIR / "data" / "benchmarks-data.js"
    tmp_path = out_path.with_suffix(".js.tmp")
    content = (
        "/* Auto-generated benchmark index series (CSI300, HSTECH, NDX100) */\n"
        f"window.BENCHMARKS_DATA = {json.dumps(bm, ensure_ascii=False, indent=2)};\n"
    )
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, out_path)
    return {k: len(v.get("series") or []) for k, v in (bm.get("benchmarks") or {}).items()}


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh live market quotes/NAVs and optionally record daily snapshot.")
    parser.add_argument("--snapshot", action="store_true", help="Record/update today's daily snapshot")
    parser.add_argument("--note", default=None, help="Optional snapshot note")
    args = parser.parse_args()

    state = store.load_state()
    updated, report = market_service.refresh_state_with_live_market(
        state,
        record_snapshot=args.snapshot,
        snapshot_note=args.note,
        snapshot_source="auto",
    )
    store.save_state(updated, create_backup=True)

    start_date = updated.get("inceptionDate") or "2026-10-21"
    report["benchmarks"] = write_benchmarks_js(start_date)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
