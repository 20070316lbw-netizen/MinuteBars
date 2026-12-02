"""Project-wide constants and paths for MinuteBars.

Data window (agreed 2026-12-01): 2022-03-07 .. 2026-11-28, 1-minute OHLCV
(Clean), IEX-only. The 2022-03-07 start is deliberate: HF Data Library bars
from that date on are derived from IEX Exchange HIST only (~2-3% of
consolidated volume -- a reference point, not the full tape). Bars before
2022-03-07 came from PiTrading's consolidated tape, a different source, so
starting here keeps the whole panel on one consistent source.
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

# --- window -----------------------------------------------------------------
START = pd.Timestamp("2022-03-07")
END = pd.Timestamp("2026-11-28")
MARKET_TIMEZONE = "America/New_York"

# --- paths ------------------------------------------------------------------
# src/minutebars/config.py -> parents[2] is the project root.
ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data"
REF_DIR = DATA_DIR / "reference"
LOGS_DIR = ROOT / "logs"
STATE_PATH = ROOT / "state.json"
UNION_PATH = REF_DIR / "membership_union.csv"
SUMMARY_PATH = DATA_DIR / "summary.csv"
SOURCES_PATH = REF_DIR / "SOURCES.json"
HF_SYMBOLS_PATH = REF_DIR / "hf_symbols.json"

# --- HF Data Library --------------------------------------------------------
API_BARS = "https://api.hfdatalibrary.com/v1/bars/{ticker}?version=clean"
API_SYMBOLS = "https://api.hfdatalibrary.com/v1/symbols"
HF_ACCOUNT_URL = "https://hfdatalibrary.com/pages/account"

MAX_RETRIES = 3
# 100 downloads/min/account -> ~1 request / 0.7 s stays under the limit.
SLEEP_BETWEEN = 0.7

# --- auth -------------------------------------------------------------------
#: Env vars (in priority order) that may hold the free HF API key.
API_KEY_ENV_VARS = ("HF_API_KEY", "HF_DATA_API_KEY")


class MissingApiKeyError(RuntimeError):
    """Raised when no HF API key is available (status: blocked_no_api_key)."""


def resolve_api_key(explicit: str | None = None) -> str:
    """Return the HF API key, or raise MissingApiKeyError with instructions.

    The key is never hard-coded and never invented. It comes from, in order:
    ``--api-key`` / explicit argument, then ``HF_API_KEY``, then
    ``HF_DATA_API_KEY``. Free key, expires every 30 days; register at
    https://hfdatalibrary.com/pages/account (name, email, password,
    institution, country, role; no credit card).
    """
    if explicit and explicit.strip():
        return explicit.strip()
    for var in API_KEY_ENV_VARS:
        value = os.environ.get(var, "").strip()
        if value:
            return value
    raise MissingApiKeyError(
        "HF_API_KEY is not set (status: blocked_no_api_key).\n"
        "HF Data Library downloads require a free API key.\n"
        f"Register at {HF_ACCOUNT_URL} (name, email, password, institution,\n"
        "country, role; no credit card). The key (hfd_...) is shown on your\n"
        "account page and expires every 30 days. Then either:\n"
        "  export HF_API_KEY='hfd_...'\n"
        "or pass --api-key 'hfd_...' to the command.\n"
        "Note: the HF website also offers S&P 500 / sector Parquet bundles on\n"
        "its Download page, but that page's bundle builder also requires a\n"
        "signed-in session (its /v1/download-token endpoint needs auth), so\n"
        "there is currently no verified no-key bulk-download URL. See\n"
        "download.py:download_bundle() for the TODO."
    )
