"""S&P 500 point-in-time constituents: build the membership union.

Sources (snapshots stored in data/reference/, see SOURCES.json there):
  - fja05680/sp500: event-dated snapshots, 1996-01-02..2026-08-18 (MIT)
  - chinobing/historical_sp500_constituents: daily snapshots,
    1996-01-02..2026-12-01 (supplement for Sep-Nov 2026 changes, which the
    fja05680 file does not cover yet)

Cross-checked against the HF Data Library public /v1/symbols list
(data/reference/hf_symbols.json, fetched 2026-12-01; file last_modified
2026-11-28).

The union is every ticker that was in the index at any point in the window
2022-03-07 .. 2026-11-28 (604 tickers as built 2026-12-01). Using the union
instead of today's list avoids survivorship bias: tickers that left the
index mid-window are still downloaded, for their in-index period only.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .config import END, HF_SYMBOLS_PATH, REF_DIR, SOURCES_PATH, START

# Ticker renames where HF holds the pre-rename file. Verified:
#   META was FB until 2022-06-09 (Meta IR release); SQ -> XYZ on 2025-01-21
#   (Block release); FI -> FISV on 2025-11-11 (Fiserv Nasdaq relisting);
#   PKI -> RVTY (PerkinElmer -> Revvity; annotated in the chinobing file).
# Caveat: an old-ticker file may end at the rename date - the download step
# records each file's actual date range in summary.csv, verify there.
ALIASES = {"META": "FB", "XYZ": "SQ", "FI": "FISV", "RVTY": "PKI"}

#: Reference snapshots that `update-constituents` re-fetches, with provenance.
REF_SOURCES = {
    "sp500_historical_components.csv": (
        "https://raw.githubusercontent.com/fja05680/sp500/master/"
        "S%26P%20500%20Historical%20Components%20%26%20Changes%20(Updated).csv",
        "fja05680/sp500",
    ),
    "sp500_historical_components_chinobing.csv": (
        "https://raw.githubusercontent.com/chinobing/historical_sp500_constituents/main/"
        "sp_500_historical_components.csv",
        "chinobing/historical_sp500_constituents",
    ),
    "sp500_changes_since_1996.csv": (
        "https://raw.githubusercontent.com/chinobing/historical_sp500_constituents/main/"
        "sp500_changes_since_1996.csv",
        "chinobing/historical_sp500_constituents",
    ),
    "sp500_constituents_current.csv": (
        "https://raw.githubusercontent.com/chinobing/historical_sp500_constituents/main/"
        "sp500_constituents.csv",
        "chinobing/historical_sp500_constituents",
    ),
}


def norm(t: str) -> str:
    """Normalize a PIT ticker to HF format: strip '(...)' notes, '.' -> '-'."""
    t = t.strip()
    t = re.sub(r"\s*\(.*?\)\s*", "", t)  # 'RVTY (Previously PKI)' -> 'RVTY'
    return t.replace(".", "-")  # BF.B -> BF-B (HF uses hyphens, no dots)


def build_union(
    ref_dir: Path = REF_DIR,
    start: pd.Timestamp = START,
    end: pd.Timestamp = END,
) -> tuple[pd.DataFrame, dict]:
    """Return (membership DataFrame, info dict) for the window [start, end]."""
    fja = pd.read_csv(ref_dir / "sp500_historical_components.csv", parse_dates=["date"]).sort_values("date")
    chi = pd.read_csv(ref_dir / "sp500_historical_components_chinobing.csv", parse_dates=["date"]).sort_values("date")

    fja_snap = set(map(norm, fja[fja["date"] <= start].iloc[-1]["tickers"].split(",")))
    chi_snap = set(map(norm, chi[chi["date"] <= start].iloc[-1]["tickers"].split(",")))
    start_snap = fja_snap | chi_snap
    end_snap = set(map(norm, chi[chi["date"] <= end].iloc[-1]["tickers"].split(",")))

    first: dict[str, pd.Timestamp] = {}
    last: dict[str, pd.Timestamp] = {}
    sources: dict[str, set] = {}

    def note(t: str, d: pd.Timestamp, src: str) -> None:
        if t not in first or d < first[t]:
            first[t] = d
        if t not in last or d > last[t]:
            last[t] = d
        sources.setdefault(t, set()).add(src)

    for t in start_snap:
        note(t, start, "snapshot_2022-03-07")
    for _, r in fja[fja["date"] > start].iterrows():
        if r["date"] > end:
            break
        for t in map(norm, r["tickers"].split(",")):
            note(t, r["date"], "fja05680")
    for _, r in chi[(chi["date"] >= start) & (chi["date"] <= end)].iterrows():
        for t in map(norm, r["tickers"].split(",")):
            note(t, r["date"], "chinobing")

    hf_path = ref_dir / "hf_symbols.json"
    hf = {s["ticker"]: s for s in json.load(open(hf_path))["symbols"]} if hf_path.exists() else {}

    rows = []
    for t in sorted(first):
        in_hf = t in hf
        alias = ALIASES.get(t, "")
        hf_ticker = t if in_hf else (alias if alias in hf else "")
        if in_hf:
            status, reason = "in_hf", ""
            size = hf[t]["size_bytes"]
        elif hf_ticker:
            status = "in_hf_via_old_ticker"
            reason = (
                f"HF holds pre-rename ticker {hf_ticker}; file may end at rename date - "
                "verify actual range after download"
            )
            size = hf[hf_ticker]["size_bytes"]
        else:
            status = "missing_in_hf"
            reason = "not in HF Data Library 1253-ticker universe (fixed snapshot; post-snapshot joiner / spin-off / recent joiner)"
            size = ""
        rows.append(
            {
                "ticker": t,
                "first_seen": first[t].date().isoformat(),
                "last_seen": last[t].date().isoformat(),
                "in_index_at_start_2022_03_07": t in start_snap,
                "in_index_at_end_2026_11_28": t in end_snap,
                "sources": ";".join(sorted(sources[t])),
                "in_hf": in_hf,
                "hf_ticker": hf_ticker,
                "hf_size_bytes": size,
                "status": status,
                "missing_reason": reason,
            }
        )

    df = pd.DataFrame(rows)
    info = {
        "union_size": len(df),
        "in_hf": int((df["status"] == "in_hf").sum()),
        "via_old_ticker": int((df["status"] == "in_hf_via_old_ticker").sum()),
        "missing_in_hf": int((df["status"] == "missing_in_hf").sum()),
        "start_snapshot_size": len(start_snap),
        "end_snapshot_size": len(end_snap),
        "unique_hf_files": len({t for t in df["hf_ticker"] if isinstance(t, str) and t != ""}),
        "est_download_mb": float(pd.to_numeric(df["hf_size_bytes"], errors="coerce").sum() / 1e6),
    }
    return df, info


def union_sha256(df: pd.DataFrame) -> str:
    return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()


def write_union(df: pd.DataFrame, union_path: Path) -> None:
    """Write membership_union.csv (the committed union file)."""
    df.to_csv(union_path, index=False)


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def github_commit(repo: str) -> dict:
    """Latest commit of a public repo (no key). Returns {} on failure."""
    try:
        req = urllib.request.Request(
            f"https://api.github.com/repos/{repo}/commits?per_page=1",
            headers={"User-Agent": "minutebars"},
        )
        with urllib.request.urlopen(req, timeout=30) as r:
            c = json.loads(r.read())[0]
        return {"sha": c["sha"], "date": c["commit"]["committer"]["date"],
                "message": c["commit"]["message"][:120]}
    except Exception:
        return {}


def download_url(url: str, dest: Path, retries: int = 3) -> None:
    last = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "minutebars"})
            with urllib.request.urlopen(req, timeout=120) as r:
                dest.write_bytes(r.read())
            return
        except Exception as e:
            last = e
            time.sleep(3 * attempt)
    raise RuntimeError(f"download failed for {url}: {last}")


def refetch_snapshots(ref_dir: Path = REF_DIR) -> dict:
    """Archive current snapshots, re-fetch all REF_SOURCES, refresh SOURCES.json.

    Returns the updated sources metadata dict. Network required; no API key.
    """
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    ref_dir.mkdir(parents=True, exist_ok=True)
    archive = ref_dir / "archive"
    archive.mkdir(exist_ok=True)
    for name in REF_SOURCES:
        p = ref_dir / name
        if p.exists():
            shutil.copy2(p, archive / f"{p.stem}_{stamp}.csv")
    for name, (url, _repo) in REF_SOURCES.items():
        download_url(url, ref_dir / name)

    sources_meta = json.loads((ref_dir / "SOURCES.json").read_text()) if (ref_dir / "SOURCES.json").exists() else {}
    for name, (url, repo) in REF_SOURCES.items():
        df = pd.read_csv(ref_dir / name)
        entry = sources_meta.get(name, {})
        entry.update({
            "source_url": url, "source_repo": repo,
            "downloaded_at": datetime.now(timezone.utc).date().isoformat(),
            "file_sha256": sha256_file(ref_dir / name), "rows": len(df),
        })
        commit = github_commit(repo)
        if commit:
            entry.update({"repo_commit_sha": commit["sha"], "repo_commit_date": commit["date"],
                          "repo_commit_message": commit["message"]})
        if "date" in df.columns:
            entry["data_date_range"] = f"{df['date'].min()} to {df['date'].max()}"
        sources_meta[name] = entry
    (ref_dir / "SOURCES.json").write_text(json.dumps(sources_meta, indent=2))
    return sources_meta


def diff_unions(old: pd.DataFrame | None, new: pd.DataFrame) -> dict:
    """Diff a rebuilt union against the previous one (tickers in/out of index)."""
    old_tickers = set(old["ticker"]) if old is not None else set()
    old_end = set(old.loc[old["in_index_at_end_2026_11_28"], "ticker"]) if old is not None else set()
    new_tickers = set(new["ticker"])
    new_end = set(new.loc[new["in_index_at_end_2026_11_28"], "ticker"])
    diff = {
        "ran_at": datetime.now(timezone.utc).isoformat(),
        "union_size_before": len(old_tickers),
        "union_size_after": len(new_tickers),
        "new_union_tickers": sorted(new_tickers - old_tickers),
        "dropped_union_tickers": sorted(old_tickers - new_tickers),
        "joined_index_since_last": sorted(new_end - old_end),
        "left_index_since_last": sorted(old_end - new_end),
    }
    diff["new_ticker_first_seen"] = {
        t: new.loc[new["ticker"] == t, "first_seen"].iloc[0]
        for t in diff["new_union_tickers"]
    }
    return diff
