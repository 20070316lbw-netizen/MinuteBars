"""Transactional DuckDB ingestion and replayable daily Parquet exports."""

from __future__ import annotations

import logging
import shutil
from contextlib import contextmanager
from datetime import date, datetime
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pandas as pd
import pyarrow.parquet as pq

from .config import DATA_DIR, MARKET_TIMEZONE, REF_DIR
from .storage import ENRICHED_BARS, input_groups, stage_inputs
from .storage_reference import REFERENCE_FILES, load_reference

LIVE_DIR = DATA_DIR / "live"
DATABASE = "minutebars.duckdb"
log = logging.getLogger("minutebars")


@contextmanager
def transaction(db: duckdb.DuckDBPyConnection):
    db.begin()
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def open_live(output: Path, memory_limit: str) -> duckdb.DuckDBPyConnection:
    output.mkdir(parents=True, exist_ok=True)
    (output / "incoming").mkdir(exist_ok=True)
    config = {
        "TimeZone": MARKET_TIMEZONE,
        "threads": 4,
        "memory_limit": memory_limit,
        "preserve_insertion_order": False,
        "partitioned_write_flush_threshold": 65536,
    }
    return duckdb.connect(str(output / DATABASE), config=config)


def schema_sql(name: str) -> str:
    return files("minutebars").joinpath(name).read_text(encoding="utf-8")


def reference_versions(ref_dir: Path) -> list[tuple[str, int, int]]:
    versions = []
    for name in sorted(REFERENCE_FILES):
        stat = (ref_dir / name).stat()
        versions.append((name, stat.st_size, stat.st_mtime_ns))
    return versions


def setup_live(db: duckdb.DuckDBPyConnection, ref_dir: Path = REF_DIR) -> pd.DataFrame:
    versions = reference_versions(ref_dir)
    union = pd.read_csv(ref_dir / "membership_union.csv", dtype={"ticker": str, "hf_ticker": str})
    db.execute(schema_sql("live_schema.sql"))
    with transaction(db):
        existing = db.execute("SELECT * FROM loaded_reference ORDER BY filename").fetchall()
        if existing and existing != versions:
            db.execute("DROP TABLE membership_spells; DROP TABLE ticker_map; "
                       "DROP TABLE companies_unmapped; DROP TABLE companies;")
        db.execute(schema_sql("schema.sql"))
        if existing != versions:
            load_reference(db, ref_dir, union)
            if existing:
                refresh_identities(db)
            db.execute("CREATE OR REPLACE TABLE stored_bar_identity AS FROM bar_identity")
            db.execute("DELETE FROM loaded_reference")
            db.executemany("INSERT INTO loaded_reference VALUES (?, ?, ?)", versions)
        else:
            db.execute("CREATE TEMP VIEW bar_identity AS SELECT * FROM stored_bar_identity")
        if reference_versions(ref_dir) != versions:
            raise ValueError("Reference inputs changed during setup. Run the command again.")
    return union


def refresh_identities(db: duckdb.DuckDBPyConnection) -> None:
    """Apply changes to proven identities and enqueue the affected exports."""
    db.execute("""
        CREATE TEMP TABLE identity_changes AS
        SELECT hf_ticker, bar_date, fresh.ticker, fresh.cik, fresh.spell_id
        FROM stored_bar_identity old
        FULL OUTER JOIN bar_identity fresh USING (hf_ticker, bar_date)
        WHERE (old.ticker, old.cik, old.spell_id)
           IS DISTINCT FROM (fresh.ticker, fresh.cik, fresh.spell_id);

        INSERT INTO pending_exports
        SELECT DISTINCT i.bar_date
        FROM identity_changes i SEMI JOIN bars_1m b
          ON b.hf_ticker = i.hf_ticker
         AND b.datetime >= i.bar_date AND b.datetime < i.bar_date + INTERVAL 1 DAY
        ON CONFLICT DO NOTHING;

        UPDATE bars_1m AS b
        SET ticker = coalesce(i.ticker, b.hf_ticker), cik = i.cik, spell_id = i.spell_id
        FROM identity_changes i
        WHERE b.hf_ticker = i.hf_ticker
          AND b.datetime >= i.bar_date AND b.datetime < i.bar_date + INTERVAL 1 DAY;

        DROP TABLE identity_changes;
    """)


def pending_path(output: Path, ticker: str) -> Path:
    return output.resolve() / "incoming" / f"{ticker}.parquet"


def apply_month(db: duckdb.DuckDBPyConnection, month: pd.Period, paths: list[str]) -> None:
    start, stop = month.start_time.to_pydatetime(), (month + 1).start_time.to_pydatetime()
    with transaction(db):
        if paths:
            db.execute(f"""
                CREATE TEMP TABLE fresh_bars AS
                WITH input_bars AS (FROM read_parquet(?, hive_partitioning = false))
                {ENRICHED_BARS}
            """, [paths])
        else:
            db.execute("CREATE TEMP TABLE fresh_bars AS FROM bars_1m LIMIT 0")
        loaded = db.execute("SELECT 1 FROM loaded_months WHERE month_start = ?", [start.date()]).fetchone()
        if not loaded:
            db.execute("INSERT INTO bars_1m SELECT * FROM fresh_bars ORDER BY datetime, hf_ticker")
            db.execute("""
                INSERT INTO pending_exports
                SELECT DISTINCT datetime::DATE FROM fresh_bars ON CONFLICT DO NOTHING
            """)
        else:
            lower, upper = db.execute("""
                SELECT greatest(min(replace_from)::TIMESTAMP, ?),
                       least(max(through_date) + INTERVAL 1 DAY, ?)
                FROM pending_downloads
                WHERE replace_from < ? AND through_date >= ?
            """, [start, stop, stop, start.date()]).fetchone()
            merge_month(db, lower, upper)
        db.execute("INSERT INTO loaded_months VALUES (?) ON CONFLICT DO NOTHING", [start.date()])
        db.execute("DROP TABLE fresh_bars")


def merge_month(db: duckdb.DuckDBPyConnection, start: datetime, stop: datetime) -> None:
    db.execute("""
        CREATE TEMP TABLE changed_bars AS
        WITH previous AS (
            SELECT b.*
            FROM bars_1m b JOIN pending_downloads d USING (hf_ticker)
            WHERE b.datetime >= ? AND b.datetime < ?
              AND b.datetime >= d.replace_from
              AND b.datetime < d.through_date + INTERVAL 1 DAY
        )
        SELECT datetime, hf_ticker, f.ticker, f.cik, f.spell_id,
               f.open, f.high, f.low, f.close, f.volume, f.source,
               f.hf_ticker IS NULL AS removed, p.hf_ticker IS NULL AS added
        FROM fresh_bars f FULL OUTER JOIN previous p USING (hf_ticker, datetime)
        WHERE f.hf_ticker IS NULL OR p.hf_ticker IS NULL
           OR (f.ticker, f.cik, f.spell_id, f.open, f.high, f.low, f.close, f.volume, f.source)
              IS DISTINCT FROM
              (p.ticker, p.cik, p.spell_id, p.open, p.high, p.low, p.close, p.volume, p.source)
    """, [start, stop])
    if db.execute("SELECT 1 FROM changed_bars WHERE NOT added LIMIT 1").fetchone():
        db.execute("""
            MERGE INTO bars_1m AS b USING (FROM changed_bars WHERE NOT added) AS c
            ON b.hf_ticker = c.hf_ticker AND b.datetime = c.datetime
           AND b.datetime >= ? AND b.datetime < ?
            WHEN MATCHED AND c.removed THEN DELETE
            WHEN MATCHED THEN UPDATE SET
                ticker = c.ticker, cik = c.cik, spell_id = c.spell_id,
                open = c.open, high = c.high, low = c.low, close = c.close,
                volume = c.volume, source = c.source;
        """, [start, stop])
    # Append new rows in time order for DuckDB's date-range scan locality.
    db.execute("""
        INSERT INTO bars_1m
        SELECT datetime, ticker, hf_ticker, cik, spell_id,
               open, high, low, close, volume, source
        FROM changed_bars WHERE added ORDER BY datetime, hf_ticker;

        INSERT INTO pending_exports
        SELECT DISTINCT datetime::DATE FROM changed_bars ON CONFLICT DO NOTHING;

        DROP TABLE changed_bars;
    """)


def apply_pending(db: duckdb.DuckDBPyConnection, output: Path) -> int:
    pending = db.execute("SELECT hf_ticker, replace_from, through_date FROM pending_downloads").fetchall()
    if not pending:
        return 0
    inputs = {ticker: pending_path(output, ticker) for ticker, _, _ in pending}
    groups = input_groups(inputs)
    affected_ranges = db.execute("""
        SELECT d.replace_from, greatest(d.last_bar_date, old.last_bar_date)
        FROM pending_downloads d LEFT JOIN hf_downloads old USING (hf_ticker)
    """).fetchall()
    months = {
        month
        for start, stop in affected_ranges if stop is not None and stop >= start
        for month in pd.period_range(start, stop, freq="M")
    }
    loaded = {pd.Period(month, freq="M") for month, in db.execute("FROM loaded_months").fetchall()}
    with TemporaryDirectory(prefix=".staging-", dir=output) as temporary:
        staging = Path(temporary) / "monthly"
        db.register("file_map", pd.DataFrame({
            "hf_ticker": list(inputs),
            "filename": [str(path) for path in inputs.values()],
        }))
        try:
            stage_inputs(db, groups, staging,
                         pd.Timestamp(min(start for _, start, _ in pending)),
                         pd.Timestamp(max(stop for _, _, stop in pending)))
        finally:
            db.unregister("file_map")
        for month in sorted(months):
            incoming = staging / f"period={month}"
            paths = sorted(str(path) for path in incoming.glob("*.parquet"))
            if paths or month in loaded:
                apply_month(db, month, paths)
            if paths:
                shutil.rmtree(incoming)
    with transaction(db):
        db.execute("""
            INSERT OR REPLACE INTO hf_downloads SELECT * EXCLUDE (replace_from) FROM pending_downloads;
            DELETE FROM pending_downloads;
        """)
    for path in inputs.values():
        path.unlink(missing_ok=True)
    return len(pending)


def export_pending(db: duckdb.DuckDBPyConnection, output: Path) -> int:
    days = db.execute("SELECT trade_date FROM pending_exports ORDER BY trade_date").fetchall()
    for day, in days:
        export_day(db, output, day)
        db.execute("DELETE FROM pending_exports WHERE trade_date = ?", [day])
    return len(days)


def export_day(db: duckdb.DuckDBPyConnection, output: Path, day: date) -> None:
    partition = output / "bars_1m" / f"year={day:%Y}" / f"month={day:%m}" / f"day={day:%d}"
    partition.mkdir(parents=True, exist_ok=True)
    target = partition / "bars.parquet"
    with TemporaryDirectory(prefix=".export-", dir=partition) as temporary:
        staged = Path(temporary) / target.name
        db.sql("""
            SELECT * FROM bars_1m
            WHERE datetime >= ? AND datetime < ? + INTERVAL 1 DAY
            ORDER BY datetime, hf_ticker
        """, params=[day, day]).write_parquet(str(staged), compression="zstd", row_group_size=122880)
        if pq.read_metadata(staged).num_rows:
            staged.replace(target)
        else:
            target.unlink(missing_ok=True)


def sync_live(db: duckdb.DuckDBPyConnection, output: Path) -> tuple[int, int]:
    applied = apply_pending(db, output)
    exported = export_pending(db, output)
    log.info("Storage synchronized: %d queued symbols applied, %d daily files updated", applied, exported)
    return applied, exported
