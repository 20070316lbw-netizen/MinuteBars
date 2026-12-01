"""Validate local Parquet files against the membership union.

Rewrites data/summary.csv from membership_union.csv + actual local files:
one row per union ticker with download_status, rows, and the actual date
range of its local file. Tickercounts are never invented -- a ticker with
no local file is reported as not_downloaded / blocked_no_api_key.
"""

from __future__ import annotations

import logging

import pandas as pd

from . import incremental
from .config import DATA_DIR, SUMMARY_PATH, UNION_PATH

log = logging.getLogger("minutebars")


def refresh_summary(union_path=UNION_PATH, data_dir=DATA_DIR, summary_path=SUMMARY_PATH) -> pd.DataFrame:
    """Rewrite summary.csv from the union + actual local files. Returns the frame."""
    union = pd.read_csv(union_path)
    rows = []
    for _, r in union.iterrows():
        ht = r["hf_ticker"] if isinstance(r["hf_ticker"], str) and r["hf_ticker"] else ""
        stat = {"download_status": "not_downloaded", "rows": "", "missing_days": "",
                "start_date": r["first_seen"], "end_date": r["last_seen"]}
        if ht:
            p = data_dir / f"{ht}.parquet"
            if p.exists() and incremental.valid_parquet(p):
                df = pd.read_parquet(p, columns=["datetime"])
                dts = pd.to_datetime(df["datetime"])
                stat.update({
                    "download_status": f"ok ({ht})",
                    "rows": len(df),
                    "start_date": dts.min().date().isoformat() if len(df) else "",
                    "end_date": dts.max().date().isoformat() if len(df) else "",
                })
            else:
                stat["download_status"] = "blocked_no_api_key"
        else:
            stat["download_status"] = "blocked_no_api_key"
        rows.append({**r.to_dict(), **stat})
    out = pd.DataFrame(rows)
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(summary_path, index=False)
    log.info("summary.csv updated: %d rows -> %s", len(out), summary_path)
    return out


def cmd_validate() -> int:
    """Report coverage of local files vs the union (no network, no key)."""
    out = refresh_summary()
    by_status = out["download_status"].value_counts().to_dict()
    log.info("coverage: %s", by_status)
    ok = out[pd.to_numeric(out["rows"], errors="coerce").notna()]
    total_rows = int(pd.to_numeric(out["rows"], errors="coerce").fillna(0).sum())
    log.info("tickers with data: %d / %d, total rows: %d", len(ok), len(out), total_rows)
    missing = out.loc[out["status"] == "missing_in_hf", "ticker"].tolist()
    log.info("tickers missing from HF universe (%d): %s", len(missing), missing)
    return 0
