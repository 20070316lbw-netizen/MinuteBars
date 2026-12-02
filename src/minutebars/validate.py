"""Report coverage of local minute bars against the membership union."""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb
import pandas as pd

from . import incremental
from .config import DATA_DIR, SUMMARY_PATH, UNION_PATH
from .live_storage import DATABASE, LIVE_DIR

log = logging.getLogger("minutebars")


def live_coverage(database: Path) -> dict:
    with duckdb.connect(str(database), read_only=True) as db:
        coverage = db.sql("""
            SELECT hf_ticker, count(*), min(datetime)::DATE, max(datetime)::DATE
            FROM bars_1m GROUP BY hf_ticker
        """).fetchall()
        downloads = db.sql("SELECT count(*) FROM pending_downloads").fetchone()[0]
        exports = db.sql("SELECT count(*) FROM pending_exports").fetchone()[0]
    log.info("live store: %d bars, %d pending downloads, %d pending Parquet exports",
             sum(row[1] for row in coverage), downloads, exports)
    return {ticker: (count, start, end) for ticker, count, start, end in coverage}


def legacy_coverage(data_dir: Path, tickers: set[str]) -> dict:
    coverage = {}
    for ticker in tickers:
        path = data_dir / f"{ticker}.parquet"
        if path.exists() and incremental.valid_parquet(path):
            dates = incremental.market_datetimes(pd.read_parquet(path, columns=["datetime"])["datetime"])
            coverage[ticker] = (
                len(dates), dates.min().date() if len(dates) else None,
                dates.max().date() if len(dates) else None,
            )
    return coverage


def refresh_summary(
    union_path=UNION_PATH, data_dir=DATA_DIR, summary_path=SUMMARY_PATH, database: Path | None = None,
) -> pd.DataFrame:
    """Report observed row counts and ranges from the selected local store."""
    union = pd.read_csv(union_path)
    coverage = (
        live_coverage(database) if database is not None
        else legacy_coverage(data_dir, set(union["hf_ticker"].dropna()))
    )
    rows = []
    for row in union.to_dict("records"):
        ticker = row["hf_ticker"]
        row["missing_days"] = ""
        if ticker in coverage:
            count, start, end = coverage[ticker]
            row.update(download_status=f"ok ({ticker})", rows=count,
                       start_date=start or "", end_date=end or "")
        else:
            status = "not_downloaded" if pd.notna(ticker) else "missing_in_hf"
            row.update(download_status=status, rows="", start_date="", end_date="")
        rows.append(row)
    out = pd.DataFrame(rows)
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(summary_path, index=False)
    log.info("summary.csv updated: %d rows -> %s", len(out), summary_path)
    return out


def cmd_validate(output: Path = LIVE_DIR) -> int:
    database = output / DATABASE
    out = refresh_summary(database=database if database.is_file() else None)
    log.info("coverage: %d / %d membership labels have local data",
             pd.to_numeric(out["rows"], errors="coerce").notna().sum(), len(out))
    return 0
