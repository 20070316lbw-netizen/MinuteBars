"""Download 1-minute OHLCV (Clean) from the HF Data Library.

Auth: free API key via --api-key, HF_API_KEY, or HF_DATA_API_KEY env var.
No key -> MissingApiKeyError (status blocked_no_api_key), exit code 2.
The key is never hard-coded and never invented.

Endpoints (verified 2026-12-01):
- GET /v1/symbols: public, no key. {ticker, last_modified, size_bytes}.
- GET /v1/bars/{ticker}?version=clean: requires X-API-Key header.
  Without a key it returns HTTP 401:
  "Authentication required. Provide your API key in the X-API-Key header
  (or log in). Get a key at https://hfdatalibrary.com/pages/account"
- Rate limit: 100 downloads/min/account -> paced to ~1 request / 0.7 s.
- Retries: 3 attempts per ticker (not for 401/403/404).
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

import pandas as pd
import requests

from . import incremental
from .config import (
    API_BARS,
    API_SYMBOLS,
    DATA_DIR,
    HF_SYMBOLS_PATH,
    LOGS_DIR,
    MAX_RETRIES,
    MissingApiKeyError,
    REF_DIR,
    SLEEP_BETWEEN,
    STATE_PATH,
    UNION_PATH,
    resolve_api_key,
)
from .constituents import build_union, diff_unions, refetch_snapshots, union_sha256, write_union

log = logging.getLogger("minutebars")


class BundleNotAvailableError(RuntimeError):
    """Raised when the --bundle fallback is requested (see download_bundle)."""


def download_bundle() -> None:
    """TODO (unverified, do not use as a no-key workaround).

    The HF website's Download page advertises "Parquet & CSV bundles by
    index & sector" and a Bundle('sp500') button, but inspecting the page
    source (2026-12-01) shows the bundle flow fetches a signed URL from
    /v1/download-token/{ticker}?version=&format=&timeframe= with a Bearer
    session token -- i.e. it also requires a signed-in account. There is
    currently NO verified static/no-key bundle download URL, so this
    function deliberately refuses to pretend otherwise. If a no-key bundle
    URL is ever confirmed, implement it here: fetch the S&P 500 bundle zip,
    extract per-ticker Parquet files into DATA_DIR, and slice each to the
    window before merging (reuse incremental.merge_append).
    """
    raise BundleNotAvailableError(
        "Bundle download is not a verified no-key fallback: the HF Download "
        "page's bundle builder fetches /v1/download-token with a signed-in "
        "session (verified from the page source 2026-12-01). Register for a "
        "free API key at https://hfdatalibrary.com/pages/account and run "
        "`minutebars update` instead."
    )


def fetch_symbols(session: requests.Session) -> dict:
    """Public endpoint, no key. Returns {ticker: {last_modified, size_bytes}}."""
    r = session.get(API_SYMBOLS, timeout=60)
    r.raise_for_status()
    return {s["ticker"]: s for s in r.json()["symbols"]}


def download_file(session: requests.Session, ticker: str, api_key: str, tmp: Path):
    """Download one whole-ticker parquet to tmp. Returns (ok, detail)."""
    headers = {"X-API-Key": api_key}
    last_err = ""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(API_BARS.format(ticker=ticker), headers=headers, timeout=180)
        except requests.RequestException as e:
            last_err = f"request error: {e}"
            log.warning("%s attempt %d: %s", ticker, attempt, last_err)
            time.sleep(5 * attempt)
            continue
        if r.status_code == 200:
            tmp.write_bytes(r.content)
            try:
                pd.read_parquet(tmp, columns=["datetime"])
            except Exception as e:
                last_err = f"bad parquet: {e}"
                tmp.unlink(missing_ok=True)
                time.sleep(5 * attempt)
                continue
            return True, f"{len(r.content) / 1e6:.1f} MB"
        if r.status_code in (401, 403):
            return False, f"auth_error HTTP {r.status_code}: {r.text[:200]}"
        if r.status_code == 404:
            return False, "HTTP 404: no such ticker in HF"
        if r.status_code == 429:
            wait = int(r.headers.get("Retry-After", 60))
            log.warning("%s rate-limited, waiting %ss", ticker, wait)
            time.sleep(wait)
            continue
        last_err = f"HTTP {r.status_code}: {r.text[:200]}"
        log.warning("%s attempt %d: %s", ticker, attempt, last_err)
        time.sleep(5 * attempt)
    return False, last_err


def refresh_symbols_cache(session: requests.Session) -> dict:
    """Refresh data/reference/hf_symbols.json from the public endpoint."""
    try:
        remote = fetch_symbols(session)
        HF_SYMBOLS_PATH.write_text(json.dumps(
            {"count": len(remote),
             "symbols": [{"ticker": t, "size_bytes": v["size_bytes"],
                          "last_modified": v["last_modified"]} for t, v in sorted(remote.items())]},
            indent=2))
        log.info("symbols list refreshed: %d tickers", len(remote))
        return remote
    except Exception as e:
        log.warning("could not refresh /v1/symbols (%s); using stored copy", e)
        return {s["ticker"]: s for s in json.loads(HF_SYMBOLS_PATH.read_text())["symbols"]}


def cmd_update(full: bool = False, tickers: str = "", limit: int = 0,
               api_key: str | None = None, bundle: bool = False) -> int:
    """Incremental price update (default). --full ignores state.json."""
    if bundle:
        download_bundle()  # raises BundleNotAvailableError, always for now
    key = resolve_api_key(api_key)  # raises MissingApiKeyError -> exit 2 in CLI

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    union = pd.read_csv(UNION_PATH)
    state = incremental.load_state(STATE_PATH)
    if full:
        log.info("FULL mode: state ignored, every file re-downloaded and rewritten")

    session = requests.Session()
    remote = refresh_symbols_cache(session)

    floors = incremental.floors_from_union(union)
    wanted = sorted(floors)
    if tickers:
        want = [t.strip() for t in tickers.split(",") if t.strip()]
        wanted = [t for t in wanted if t in want]
    if limit:
        wanted = wanted[:limit]
    log.info("tickers to consider: %d unique HF files (mode: %s)", len(wanted), "full" if full else "incremental")

    results, failed = {}, []
    for i, t in enumerate(wanted, 1):
        out = DATA_DIR / f"{t}.parquet"
        tmp = DATA_DIR / f"{t}.parquet.tmp"
        lmax, lrows = incremental.local_max(out)
        st = state["tickers"].get(t, {})
        rem = remote.get(t, {})
        if not full and incremental.should_skip(lmax, st, rem):
            results[t] = {"status": "skipped_unchanged", "detail": f"{lrows} rows, max {lmax}"}
            log.info("[%d/%d] %s: skipped_unchanged - %s", i, len(wanted), t, results[t]["detail"])
            continue
        ok, detail = download_file(session, t, key, tmp)
        if not ok:
            results[t] = {"status": "failed" if not detail.startswith("auth_error") else "auth_error",
                          "detail": detail}
            if detail.startswith("auth_error"):
                log.error("Authentication failed, stopping. %s", detail)
                break
            failed.append({"ticker": t, "detail": detail})
            log.info("[%d/%d] %s: failed - %s", i, len(wanted), t, detail)
            continue
        floor = incremental.window_floor(floors[t])
        total, n_new, dmin, dmax = incremental.merge_append(out, tmp, floor, None if full else lmax)
        state["tickers"][t] = {
            "last_bar": dmax.isoformat() if pd.notna(dmax) else None,
            "rows": int(total),
            "remote_last_modified": rem.get("last_modified"),
            "remote_size_bytes": rem.get("size_bytes"),
            "status": "ok",
        }
        results[t] = {"status": "ok", "detail": f"{total} rows (+{n_new} new), {dmin}..{dmax}"}
        log.info("[%d/%d] %s: ok - %s", i, len(wanted), t, results[t]["detail"])
        time.sleep(SLEEP_BETWEEN)

    (LOGS_DIR / "failed.json").write_text(json.dumps(failed, indent=2))
    state["union_sha256"] = union_sha256(union)
    incremental.save_state(state, STATE_PATH)
    ok_n = sum(1 for v in results.values() if v["status"] in ("ok", "skipped_unchanged"))
    log.info("done: %d ok/skipped, %d failed, %d attempted", ok_n, len(failed), len(results))
    from .validate import refresh_summary  # local import: validate imports download? no, avoid cycles
    refresh_summary()
    return 0


def cmd_update_constituents(with_prices: bool = False, dry_run: bool = False,
                            api_key: str | None = None) -> int:
    """Re-fetch membership snapshots, rebuild the union, print the diff.

    --dry-run: read only the LOCAL snapshots, rebuild the union in memory,
    print the diff, write nothing, touch no network. Used by tests and by
    `uv run minutebars update-constituents --dry-run`.
    """
    old_union = pd.read_csv(UNION_PATH) if UNION_PATH.exists() else None

    if dry_run:
        new_union, info = build_union()
        diff = diff_unions(old_union, new_union)
        log.info("[dry-run] union: %d -> %d tickers (no files written, no network)",
                 diff["union_size_before"], diff["union_size_after"])
        log.info("[dry-run] new union tickers (%d): %s", len(diff["new_union_tickers"]), diff["new_union_tickers"])
        log.info("[dry-run] dropped union tickers (%d): %s", len(diff["dropped_union_tickers"]), diff["dropped_union_tickers"])
        log.info("[dry-run] joined index since last (%d): %s", len(diff["joined_index_since_last"]), diff["joined_index_since_last"])
        log.info("[dry-run] left index since last (%d): %s", len(diff["left_index_since_last"]), diff["left_index_since_last"])
        log.info("[dry-run] info: %s", info)
        return 0

    stamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    refetch_snapshots(REF_DIR)
    log.info("reference snapshots re-fetched and archived")

    new_union, info = build_union()
    write_union(new_union, UNION_PATH)
    diff = diff_unions(old_union, new_union)
    diff["info"] = info
    diff_path = LOGS_DIR / f"constituents_diff_{stamp}.json"
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    diff_path.write_text(json.dumps(diff, indent=2))
    log.info("union: %d -> %d tickers", diff["union_size_before"], diff["union_size_after"])
    log.info("new union tickers (%d): %s", len(diff["new_union_tickers"]), diff["new_union_tickers"])
    log.info("dropped union tickers (%d): %s", len(diff["dropped_union_tickers"]), diff["dropped_union_tickers"])
    log.info("joined index since last (%d): %s", len(diff["joined_index_since_last"]), diff["joined_index_since_last"])
    log.info("left index since last (%d): %s", len(diff["left_index_since_last"]), diff["left_index_since_last"])
    log.info("diff written to %s; membership_union.csv updated", diff_path)
    if with_prices:
        log.info("--with-prices: running incremental price update on the new union")
        return cmd_update(full=False, api_key=api_key)
    log.info("prices NOT downloaded. Run: minutebars update")
    return 0
