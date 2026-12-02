"""Incremental-update state: what has been downloaded, and what is new.

Design (inherited from the original download_sp500.py, verified 2026-12-01):
HF's API has NO server-side date-range filter -- their docs say "There is
no server-side date filtering: you download a ticker's full history once
and slice it locally". So "incremental" here cannot mean "the server only
sends new bars". It means two things, both implemented here:

1. Skip unchanged files entirely: ``state.json`` records, per HF ticker,
   the remote file version seen (``last_modified`` + ``size_bytes`` from the
   public /v1/symbols endpoint). On ``update`` a ticker is skipped with ZERO
   download when the remote version is unchanged since the last run.
2. Merge only new bars locally: when the remote file changed, the file is
   re-downloaded and only bars newer than the local max datetime are
   appended (deduplicated on datetime).

A daily refresh therefore re-downloads only files whose remote version
changed (each file is ~5-8 MB).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from .config import END, MARKET_TIMEZONE, START, STATE_PATH

STATE_VERSION = 1


def load_state(state_path: Path = STATE_PATH) -> dict:
    if state_path.exists():
        try:
            return json.loads(state_path.read_text())
        except Exception:
            pass  # unreadable state: start fresh, never crash on it
    return {
        "version": STATE_VERSION,
        "window": {"start": "2022-03-07", "end": "2026-11-28"},
        "updated_at": None,
        "union_sha256": None,
        "tickers": {},
    }


def save_state(state: dict, state_path: Path = STATE_PATH) -> None:
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, indent=2))


def valid_parquet(path: Path) -> bool:
    try:
        pd.read_parquet(path, columns=["datetime"])
        return True
    except Exception:
        return False


def market_datetimes(values: pd.Series) -> pd.Series:
    dates = pd.to_datetime(values)
    if dates.dt.tz is not None:
        dates = dates.dt.tz_convert(MARKET_TIMEZONE).dt.tz_localize(None)
    return dates


def local_max(path: Path) -> tuple[pd.Timestamp | None, int]:
    """(max datetime, row count) of a local parquet file, or (None, 0)."""
    try:
        df = pd.read_parquet(path, columns=["datetime"])
        dates = market_datetimes(df["datetime"])
    except (OSError, ValueError, TypeError, KeyError):
        return None, 0
    if not dates.notna().any():
        return None, 0
    return dates.max(), len(df)


def should_skip(
    local_max_dt: pd.Timestamp | None,
    state_entry: dict,
    remote_entry: dict,
) -> bool:
    """True when the remote file is unchanged AND a local file exists."""
    return bool(
        local_max_dt is not None
        and state_entry.get("remote_last_modified")
        and state_entry.get("remote_last_modified") == remote_entry.get("last_modified")
        and state_entry.get("remote_size_bytes") == remote_entry.get("size_bytes")
    )


def merge_append(
    out: Path,
    tmp: Path,
    floor: pd.Timestamp,
    local_max_dt: pd.Timestamp | None,
    end: pd.Timestamp = END,
) -> tuple[int, int, pd.Timestamp, pd.Timestamp]:
    """Merge a freshly downloaded full-history file into the local file.

    Only bars newer than the local max datetime are appended (deduplicated
    on datetime); bars before ``floor`` (window start / ticker first_seen)
    are dropped. Returns (total_rows, new_rows, min_dt, max_dt).
    """
    new = pd.read_parquet(tmp)
    new["datetime"] = market_datetimes(new["datetime"])
    stop = end.normalize() + pd.Timedelta(days=1)
    new = new.loc[(new["datetime"] >= floor) & (new["datetime"] < stop)]
    new = new.drop_duplicates(subset=["datetime"], keep="last")
    if local_max_dt is not None and out.exists():
        old = pd.read_parquet(out)
        old["datetime"] = market_datetimes(old["datetime"])
        fresh = new.loc[new["datetime"] > local_max_dt]
        merged = pd.concat([old, fresh]).drop_duplicates(subset=["datetime"], keep="last")
        n_new = len(fresh)
    else:
        merged, n_new = new, len(new)
    merged = merged.sort_values("datetime")
    with TemporaryDirectory(prefix=".bars-", dir=out.parent) as work:
        staged = Path(work) / out.name
        merged.to_parquet(staged, index=False)
        staged.replace(out)
    tmp.unlink(missing_ok=True)
    dts = merged["datetime"]
    return len(merged), n_new, dts.min(), dts.max()


def floors_from_union(union: pd.DataFrame) -> dict[str, pd.Timestamp]:
    """Earliest first_seen per HF file.

    A file can serve several union tickers (e.g. FB serves FB and META);
    use the earliest join date as the floor. New joiners are backfilled
    only from their first_seen, not from 2022-03-07.
    """
    floors: dict[str, pd.Timestamp] = {}
    for _, r in union.iterrows():
        ht = r["hf_ticker"] if isinstance(r["hf_ticker"], str) and r["hf_ticker"] else ""
        if not ht:
            continue
        fs = pd.Timestamp(r["first_seen"])
        floors[ht] = min(floors.get(ht, fs), fs)
    return floors


def window_floor(floor: pd.Timestamp, start: pd.Timestamp = START) -> pd.Timestamp:
    """A ticker's download floor never precedes the project window start."""
    return max(start, floor)
