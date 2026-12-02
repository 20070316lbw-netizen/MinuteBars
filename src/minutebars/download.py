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
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import pyarrow.parquet as pq
import requests

from . import incremental
from .config import (
    API_BARS,
    API_SYMBOLS,
    DATA_DIR,
    MARKET_TIMEZONE,
    START,
    LOGS_DIR,
    MAX_RETRIES,
    REF_DIR,
    SLEEP_BETWEEN,
    UNION_PATH,
    resolve_api_key,
)
from .constituents import build_union, diff_unions, refetch_snapshots, write_union
from .live_storage import LIVE_DIR, open_live, pending_path, setup_live, sync_live
from .storage import OHLCV

log = logging.getLogger("minutebars")
RECHECK_DAYS = 7


class DownloadCheckpoint(NamedTuple):
    remote_last_modified: str | None
    remote_size_bytes: int | None
    first_date: date
    through_date: date
    last_bar_date: date | None
    available_last_date: date | None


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
                columns = {name.lower() for name in pq.read_schema(tmp).names}
                if "datetime" not in columns:
                    raise ValueError("missing datetime column")
            except Exception as e:
                last_err = f"bad parquet: {e}"
                tmp.unlink(missing_ok=True)
                time.sleep(5 * attempt)
                continue
            return True, f"{len(r.content) / 1e6:.1f} MB"
        if r.status_code in (401, 403):
            return False, f"auth_error HTTP {r.status_code}"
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


def queue_download(
    db: duckdb.DuckDBPyConnection,
    output: Path,
    ticker: str,
    downloaded: Path,
    version: tuple[str | None, int | None],
    floor: date,
    through: date,
    replace_from: date,
) -> None:
    columns = {name.lower(): name for name in pq.read_schema(downloaded).names}
    required = OHLCV | {"datetime"}
    missing = required - columns.keys()
    if missing:
        raise ValueError(f"{ticker}: missing columns {', '.join(sorted(missing))}")
    fields = sorted(required | ({"source"} & columns.keys()))
    frame = pd.read_parquet(downloaded, columns=[columns[name] for name in fields])
    frame.columns = fields
    frame["datetime"] = incremental.market_datetimes(frame["datetime"])
    dates = frame["datetime"]
    if dates.isna().any():
        raise ValueError(f"{ticker}: null timestamps in downloaded file")
    available_last = dates.max().date() if not dates.empty else None
    in_window = dates.ge(pd.Timestamp(floor)) & dates.lt(pd.Timestamp(through + timedelta(days=1)))
    last = dates[in_window].max()
    recent = frame.loc[in_window & dates.ge(pd.Timestamp(replace_from))]
    recent = recent.drop_duplicates("datetime", keep="last")
    for field in sorted(OHLCV):
        recent[field] = pd.to_numeric(recent[field], errors="raise")
        if recent[field].isna().any():
            raise ValueError(f"{ticker}: null {field} values in downloaded file")
    # Cast with safe Arrow-compatible pandas types before recording the checkpoint.
    try:
        recent["volume"] = recent["volume"].astype("Int64")
    except TypeError as exc:
        raise ValueError(f"{ticker}: volume must contain whole numbers") from exc

    # Publish the file before recording its checkpoint. The updater holds DuckDB's
    # writer lock and replays all existing checkpoints before staging new inputs.
    with TemporaryDirectory(prefix=".download-", dir=output / "incoming") as temporary:
        staged = Path(temporary) / "bars.parquet"
        recent.to_parquet(staged, index=False, compression="zstd")
        staged.replace(pending_path(output, ticker))
    db.execute("INSERT INTO pending_downloads VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [
        ticker, *version, floor, through, last.date() if pd.notna(last) else None,
        available_last, replace_from,
    ])


def cmd_update(
    full: bool = False,
    tickers: str = "",
    limit: int = 0,
    api_key: str | None = None,
    bundle: bool = False,
    through: date | None = None,
    output: Path = LIVE_DIR,
    memory_limit: str = "4GB",
) -> int:
    """Download only changed symbols, then apply queued bars and exports."""
    if bundle:
        download_bundle()
    key = resolve_api_key(api_key)
    through = through or datetime.now(ZoneInfo(MARKET_TIMEZONE)).date()
    if through < START.date():
        raise ValueError(f"--through must be on or after {START.date()}")

    with open_live(output, memory_limit) as db, requests.Session() as session:
        union = setup_live(db, REF_DIR)
        sync_live(db, output)
        floors = incremental.floors_from_union(union)
        selected = {t.strip().upper() for t in tickers.split(",") if t.strip()}
        unknown = selected - floors.keys()
        if unknown:
            raise ValueError(f"Unknown HF ticker(s): {', '.join(sorted(unknown))}")
        wanted = sorted(selected or floors.keys())
        if limit:
            wanted = wanted[:limit]
        previous = {
            ticker: DownloadCheckpoint(*state)
            for ticker, *state in db.execute("SELECT * FROM hf_downloads").fetchall()
        }
        later = [t for t in wanted if t in previous and previous[t].through_date > through]
        if later:
            raise ValueError(f"--through precedes the prior update for {later[0]}; use a fresh --output-dir for an earlier window.")
        remote = fetch_symbols(session)
        failed = 0
        auth_failed = False
        for index, ticker in enumerate(wanted, 1):
            if not re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]*", ticker):
                raise ValueError(f"Invalid HF ticker: {ticker!r}")
            floor = incremental.window_floor(floors[ticker]).date()
            if floor > through:
                continue
            entry = remote.get(ticker, {})
            version = (entry.get("last_modified"), entry.get("size_bytes"))
            replace_from = replace_start(previous.get(ticker), version, floor, through, full)
            if replace_from is None:
                log.info("[%d/%d] %s: remote file unchanged", index, len(wanted), ticker)
                continue

            with TemporaryDirectory(prefix=".fetch-", dir=output / "incoming") as temporary:
                downloaded = Path(temporary) / "bars.parquet"
                ok, detail = download_file(session, ticker, key, downloaded)
                if ok:
                    queue_download(db, output, ticker, downloaded, version, floor, through, replace_from)
                    log.info("[%d/%d] %s: queued from %s", index, len(wanted), ticker, replace_from)
                else:
                    failed += 1
                    auth_failed = detail.startswith("auth_error")
                    log.error("[%d/%d] %s: %s", index, len(wanted), ticker, detail)
            if auth_failed:
                break
            time.sleep(SLEEP_BETWEEN)
        sync_live(db, output)
    return 2 if auth_failed else int(bool(failed))


def replace_start(
    prior: DownloadCheckpoint | None,
    version: tuple[str | None, int | None],
    floor: date,
    through: date,
    full: bool,
) -> date | None:
    if prior is None:
        return floor
    if full or prior.first_date != floor:
        return min(floor, prior.first_date)
    unchanged = (
        None not in version and version == (prior.remote_last_modified, prior.remote_size_bytes)
    )
    already_covered = (
        through <= prior.through_date
        or prior.available_last_date is None
        or prior.available_last_date <= prior.through_date
    )
    if unchanged and already_covered:
        return None
    # Revisit a short overlap for clean-file corrections and removals. When a
    # symbol had no bars, its earliest eligible date still needs a backfill.
    return max(floor, (prior.last_bar_date or floor) - timedelta(days=RECHECK_DAYS - 1))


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
