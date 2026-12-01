#!/usr/bin/env python3
"""Download S&P 500 1-minute bars via the registered HF connector.

This is a ONE-OFF driver for the 2026-12-01 bulk download. It does NOT
replace the portable `minutebars update` command (which takes a free API
key from --api-key / HF_API_KEY env var). It only exists because the HF
API key is already connected in this workspace's secure credential store
(custom.hfdatalibrary) and the portable path was blocked on a missing key.

Auth: the connector helper
    ~/workspace/custom-connectors/custom.hfdatalibrary/bin/hf_bars.py
uses the authd surrogate internally (requests, never urllib). This script
never sees, reads, logs, or writes the raw key: it only calls the helper
as a subprocess and parses its exit code / stderr HTTP status line.

Per ticker:
  - subprocess: python3 <helper> bars <TICKER> --version clean --out <tmp>
    (AAPL is reused from /tmp/AAPL_test.parquet, already verified
    8,310,160 bytes / 447,074 rows, instead of re-downloading it)
  - merge with src/minutebars/incremental.merge_append: drop bars before
    the ticker's first_seen (window_floor), dedupe on datetime, sort,
    write to data/<HF_TICKER>.parquet
  - update state.json (last_bar, rows, remote_last_modified,
    remote_size_bytes) and save it every 25 tickers + at the end, so an
    interrupted run resumes instead of restarting.

Pacing / retries (HF limit: 100 downloads/min):
  - sleep 0.7 s between downloads
  - max 3 attempts per ticker
  - HTTP 401/403 -> stop immediately, save state, exit 2
  - HTTP 429 -> wait Retry-After (default 60 s), then retry
  - HTTP 404 -> record failed, skip, no retry
  - other errors -> backoff 5s * attempt, then retry

Resume: a ticker is skipped with zero download when state.json says its
remote version (last_modified + size_bytes from
data/reference/hf_symbols.json) is unchanged and a local parquet exists.

Usage (run from the MinuteBars project root, with its venv):
    .venv/bin/python scripts/download_via_connector.py [--limit N] [--tickers A,MSFT] [--full]
    # test first with a couple of tickers, then run the full 537 in background
    nohup .venv/bin/python scripts/download_via_connector.py > logs/download_via_connector_nohup.log 2>&1 &
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

# --- paths ------------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from minutebars import incremental  # noqa: E402
from minutebars.config import DATA_DIR, HF_SYMBOLS_PATH, LOGS_DIR, STATE_PATH, UNION_PATH  # noqa: E402
from minutebars.constituents import union_sha256  # noqa: E402

HELPER = Path.home() / "workspace/custom-connectors/custom.hfdatalibrary/bin/hf_bars.py"
AAPL_REUSE = Path("/tmp/AAPL_test.parquet")
SLEEP_BETWEEN = 0.7
MAX_RETRIES = 3

log = logging.getLogger("download_via_connector")


def setup_logging() -> Path:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = LOGS_DIR / f"download_via_connector_{stamp}.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(log_path), logging.StreamHandler(sys.stdout)],
        force=True,
    )
    return log_path


def parse_http_code(stderr: str) -> int | None:
    m = re.search(r"HTTP (\d{3})", stderr or "")
    return int(m.group(1)) if m else None


def parse_retry_after(stderr: str, default: int = 60) -> int:
    m = re.search(r"Retry-After[:\s]+(\d+)", stderr or "")
    return int(m.group(1)) if m else default


def download_one(ticker: str, tmp: Path) -> tuple[bool, str, int | None]:
    """Download one ticker via the connector helper. Returns (ok, detail, http_code)."""
    if ticker == "AAPL" and AAPL_REUSE.exists():
        shutil.copyfile(AAPL_REUSE, tmp)
        return True, f"reused /tmp/AAPL_test.parquet ({AAPL_REUSE.stat().st_size} bytes)", None
    last_err, last_code = "", None
    for attempt in range(1, MAX_RETRIES + 1):
        if tmp.exists():
            tmp.unlink()
        try:
            proc = subprocess.run(
                [sys.executable, str(HELPER), "bars", ticker, "--version", "clean", "--out", str(tmp)],
                capture_output=True, text=True, timeout=300,
            )
        except subprocess.TimeoutExpired:
            last_err = "helper timed out after 300s"
            log.warning("%s attempt %d: %s", ticker, attempt, last_err)
            time.sleep(5 * attempt)
            continue
        code = parse_http_code(proc.stderr)
        last_code = code
        if proc.returncode == 0 and tmp.exists() and tmp.stat().st_size > 0:
            try:
                pd.read_parquet(tmp, columns=["datetime"])
            except Exception as e:  # bad parquet: retry
                last_err = f"bad parquet: {e}"
                tmp.unlink(missing_ok=True)
                log.warning("%s attempt %d: %s", ticker, attempt, last_err)
                time.sleep(5 * attempt)
                continue
            return True, (proc.stdout or "").strip() or f"{tmp.stat().st_size} bytes", None
        detail = (proc.stderr or proc.stdout or "").strip()[:300]
        if code in (401, 403):
            return False, f"auth_error HTTP {code}: {detail}", code
        if code == 404:
            return False, f"HTTP 404: no such ticker in HF", code
        if code == 429:
            wait = parse_retry_after(proc.stderr)
            log.warning("%s rate-limited (429), waiting %ss", ticker, wait)
            time.sleep(wait)
            last_err = f"HTTP 429 (waited {wait}s)"
            continue
        last_err = f"HTTP {code}: {detail}" if code else f"helper exit {proc.returncode}: {detail}"
        log.warning("%s attempt %d: %s", ticker, attempt, last_err)
        time.sleep(5 * attempt)
    return False, last_err, last_code


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=0, help="only first N HF tickers")
    ap.add_argument("--tickers", default="", help="comma-separated HF tickers to run")
    ap.add_argument("--full", action="store_true", help="ignore state.json, re-download everything")
    ap.add_argument("--sleep", type=float, default=SLEEP_BETWEEN)
    args = ap.parse_args()

    log_path = setup_logging()
    log.info("driver start: root=%s log=%s full=%s limit=%d tickers=%s",
             ROOT, log_path, args.full, args.limit, args.tickers or "-")
    if not HELPER.exists():
        log.error("connector helper not found: %s", HELPER)
        return 2

    union = pd.read_csv(UNION_PATH)
    state = incremental.load_state(STATE_PATH)
    remote = {s["ticker"]: s for s in json.loads(HF_SYMBOLS_PATH.read_text())["symbols"]}
    floors = incremental.floors_from_union(union)
    wanted = sorted(floors)
    if args.tickers:
        want = [t.strip() for t in args.tickers.split(",") if t.strip()]
        wanted = [t for t in wanted if t in want]
    if args.limit:
        wanted = wanted[: args.limit]
    log.info("tickers to consider: %d unique HF files", len(wanted))

    results: dict[str, dict] = {}
    failed: list[dict] = []
    auth_error: str | None = None
    try:
        for i, t in enumerate(wanted, 1):
            out = DATA_DIR / f"{t}.parquet"
            tmp = DATA_DIR / f"{t}.parquet.tmp"
            lmax, lrows = incremental.local_max(out)
            st = state["tickers"].get(t, {})
            rem = remote.get(t, {})
            if not args.full and incremental.should_skip(lmax, st, rem):
                results[t] = {"status": "skipped_unchanged", "detail": f"{lrows} rows, max {lmax}"}
                log.info("[%d/%d] %s: skipped_unchanged - %s", i, len(wanted), t, results[t]["detail"])
                continue
            ok, detail, code = download_one(t, tmp)
            if not ok:
                if code in (401, 403):
                    auth_error = detail
                    results[t] = {"status": "auth_error", "detail": detail}
                    log.error("Authentication failed, stopping. %s", detail)
                    break
                results[t] = {"status": "failed", "detail": detail}
                failed.append({"ticker": t, "detail": detail})
                log.info("[%d/%d] %s: failed - %s", i, len(wanted), t, detail)
                time.sleep(args.sleep)
                continue
            floor = incremental.window_floor(floors[t])
            total, n_new, dmin, dmax = incremental.merge_append(out, tmp, floor, None if args.full else lmax)
            state["tickers"][t] = {
                "last_bar": dmax.isoformat() if pd.notna(dmax) else None,
                "rows": int(total),
                "remote_last_modified": rem.get("last_modified"),
                "remote_size_bytes": rem.get("size_bytes"),
                "status": "ok",
            }
            results[t] = {"status": "ok", "detail": f"{total} rows (+{n_new} new), {dmin}..{dmax}"}
            log.info("[%d/%d] %s: ok - %s", i, len(wanted), t, results[t]["detail"])
            if i % 25 == 0:
                state["union_sha256"] = union_sha256(union)
                incremental.save_state(state, STATE_PATH)
                log.info("state checkpoint saved after %d tickers", i)
            time.sleep(args.sleep)
    except KeyboardInterrupt:
        log.warning("interrupted by user; saving state before exit")
    finally:
        state["union_sha256"] = union_sha256(union)
        incremental.save_state(state, STATE_PATH)
        out_json = LOGS_DIR / "download_via_connector_results.json"
        out_json.write_text(json.dumps(
            {"ran_at": datetime.now(timezone.utc).isoformat(), "results": results,
             "failed": failed, "auth_error": auth_error}, indent=2))
        log.info("results written to %s", out_json)

    ok_n = sum(1 for v in results.values() if v["status"] in ("ok", "skipped_unchanged"))
    log.info("done: %d ok/skipped, %d failed, %d attempted, log=%s", ok_n, len(failed), len(results), log_path)
    if failed:
        log.info("failed tickers: %s", [f["ticker"] for f in failed])
    return 2 if auth_error else 0


if __name__ == "__main__":
    raise SystemExit(main())
