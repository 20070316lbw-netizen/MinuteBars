"""Load offline identity and point-in-time membership references."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

import duckdb
import pandas as pd

from .config import END, START
from .constituents import norm

PRIMARY_SNAPSHOT = "sp500_historical_components_chinobing.csv"
SECONDARY_SNAPSHOT = "sp500_historical_components.csv"
REFERENCE_FILES = (
    PRIMARY_SNAPSHOT,
    SECONDARY_SNAPSHOT,
    "membership_union.csv",
    "ticker_cik_map.csv",
    "companies.csv",
    "sp500_constituents_current.csv",
)
SHORT_GAP_DAYS = 30
DAY = pd.Timedelta(days=1)


def observed_spells(path: Path) -> dict[str, list[tuple[pd.Timestamp, pd.Timestamp]]]:
    """Convert consecutive snapshots to inclusive, window-clipped date intervals."""
    snapshots = (
        pd.read_csv(path, parse_dates=["date"], usecols=["date", "tickers"])
        .drop_duplicates("date", keep="last")
        .sort_values("date")
    )
    prior = snapshots.loc[snapshots.date <= START].tail(1)
    if prior.empty:
        raise ValueError(f"{path.name} has no snapshot at or before {START.date()}")
    snapshots = pd.concat([prior, snapshots.loc[snapshots.date.between(START, END, inclusive="right")]])
    opened = {}
    spells = defaultdict(list)
    for date, tickers in snapshots.itertuples(index=False, name=None):
        members = {norm(ticker) for ticker in tickers.split(",") if ticker.strip()}
        for ticker in opened.keys() - members:
            spells[ticker].append((opened.pop(ticker), date - DAY))
        for ticker in members - opened.keys():
            opened[ticker] = max(date, START)
    for ticker, start in opened.items():
        spells[ticker].append((start, END))
    return spells


def build_spells(ref_dir: Path, union: pd.DataFrame) -> pd.DataFrame:
    primary = observed_spells(ref_dir / PRIMARY_SNAPSHOT)
    secondary = observed_spells(ref_dir / SECONDARY_SNAPSHOT)
    rows = []
    for ticker in sorted(union["ticker"]):
        intervals = primary.get(ticker) or secondary.get(ticker, [])
        merged = []
        for start, end in intervals:
            if merged and (start - merged[-1][1] - DAY).days < SHORT_GAP_DAYS:
                merged[-1] = (merged[-1][0], end)
            else:
                merged.append((start, end))
        previous_end = None
        for number, (start, end) in enumerate(merged, 1):
            gap = None if previous_end is None else (start - previous_end - DAY).days
            rows.append((f"{ticker}-{number}", ticker, number, start, end, gap, ticker not in primary))
            previous_end = end
    return pd.DataFrame(rows, columns=[
        "spell_id", "ticker", "spell_no", "spell_start", "spell_end",
        "gap_days_prev", "secondary_only",
    ])


def load_reference(db: duckdb.DuckDBPyConnection, ref_dir: Path, union: pd.DataFrame) -> None:
    companies = pd.read_csv(ref_dir / "companies.csv", dtype={"cik": "Int64"})
    current = pd.read_csv(ref_dir / "sp500_constituents_current.csv", usecols=["symbol"])
    current_symbols = set(current["symbol"].map(norm))
    current_tickers = []
    for tickers in companies["tickers"]:
        matches = current_symbols.intersection(tickers.split(";"))
        current_tickers.append(next(iter(matches)) if len(matches) == 1 else None)
    companies["ticker_current"] = current_tickers
    mapping = pd.read_csv(ref_dir / "ticker_cik_map.csv", dtype={"cik": "Int64"})
    spells = build_spells(ref_dir, union)
    db.register("input_companies", companies)
    db.register("input_mapping", mapping)
    db.register("input_spells", spells)
    db.register("input_union", union)
    db.execute("""
        INSERT INTO companies
        SELECT cik, legal_name, ticker_current, first_seen, last_seen, source, confidence
        FROM input_companies;

        INSERT INTO ticker_map
        SELECT ticker, cik, first_seen, last_seen, source, confidence
        FROM input_mapping WHERE cik IS NOT NULL;

        INSERT INTO companies_unmapped
        SELECT u.ticker, max(m.legal_name), u.first_seen, u.last_seen, 'no_cik_in_reference'
        FROM input_union u
        LEFT JOIN input_mapping m USING (ticker)
        GROUP BY u.ticker, u.first_seen, u.last_seen
        HAVING count(m.cik) = 0;

        INSERT INTO membership_spells
        SELECT s.spell_id, s.ticker,
               CASE WHEN count(DISTINCT m.cik) = 1 THEN min(m.cik) END,
               s.spell_no, s.spell_start, s.spell_end, s.gap_days_prev,
               s.secondary_only OR count(DISTINCT m.cik) <> 1
                   OR min(m.valid_from) > s.spell_start OR max(m.valid_to) < s.spell_end
                   OR coalesce(s.gap_days_prev BETWEEN 30 AND 180, false)
        FROM input_spells s LEFT JOIN ticker_map m
          ON s.ticker = m.ticker
         AND s.spell_start <= m.valid_to AND s.spell_end >= m.valid_from
        GROUP BY s.spell_id, s.ticker, s.spell_no, s.spell_start, s.spell_end,
                 s.gap_days_prev, s.secondary_only;

        CREATE TEMP TABLE bar_identity AS
        WITH candidates AS (
            SELECT u.hf_ticker, d.datetime::DATE AS bar_date, s.ticker, s.spell_id, m.cik
            FROM membership_spells s
            JOIN input_union u USING (ticker)
            CROSS JOIN LATERAL generate_series(s.spell_start, s.spell_end, INTERVAL 1 DAY) d(datetime)
            LEFT JOIN ticker_map m
              ON m.ticker = s.ticker AND m.cik = s.cik
             AND d.datetime::DATE BETWEEN m.valid_from AND m.valid_to
            WHERE u.hf_ticker IS NOT NULL
        )
        SELECT hf_ticker, bar_date, min(ticker) AS ticker, min(spell_id) AS spell_id, min(cik) AS cik
        FROM candidates
        GROUP BY hf_ticker, bar_date
        HAVING count(DISTINCT spell_id) = 1;
    """)
    for table in ("input_companies", "input_mapping", "input_spells", "input_union"):
        db.unregister(table)
