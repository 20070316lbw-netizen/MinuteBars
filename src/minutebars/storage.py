"""Build DuckDB and monthly Parquet snapshots from local minute bars."""

from __future__ import annotations

import csv
import json
import logging
import re
import shutil
from collections import defaultdict
from datetime import datetime, timezone
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .config import DATA_DIR, END, MARKET_TIMEZONE, REF_DIR, START
from .storage_reference import DAY, REFERENCE_FILES, load_reference

OUTPUT_DIR = DATA_DIR / "storage"
OHLCV = {"open", "high", "low", "close", "volume"}
log = logging.getLogger("minutebars")


def local_inputs(raw_dir: Path, file_map: Path | None, known_tickers: set[str]) -> dict[str, Path]:
    if file_map is None:
        candidates = [(path.stem, path) for path in sorted(raw_dir.glob("*.parquet"))]
        unknown = sorted({ticker for ticker, _ in candidates} - known_tickers)
        if unknown:
            raise ValueError(f"Unrecognized filenames: {', '.join(unknown[:5])}. Use --file-map to identify them.")
    else:
        with file_map.open(newline="", encoding="utf-8-sig") as file:
            reader = csv.DictReader(file)
            if not {"hf_ticker", "path"}.issubset(reader.fieldnames or ()):
                raise ValueError("--file-map requires hf_ticker,path columns")
            candidates = [
                ((row["hf_ticker"] or "").strip(), raw_dir / (row["path"] or "").strip())
                for row in reader
            ]

    inputs = {}
    seen_paths = set()
    for ticker, path in candidates:
        path = path.resolve()
        if not re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]*", ticker):
            raise ValueError(f"Invalid HF ticker: {ticker!r}")
        if ticker in inputs or path in seen_paths:
            raise ValueError(f"Each HF ticker and path must appear once: {ticker}, {path}")
        if path.suffix.lower() != ".parquet" or not path.is_file():
            raise ValueError(f"Missing Parquet file for {ticker}: {path}")
        inputs[ticker] = path
        seen_paths.add(path)
    if not inputs:
        raise ValueError(f"No local Parquet files found in {raw_dir}")
    return inputs


def input_groups(inputs: dict[str, Path]) -> dict[tuple[bool, bool], list[str]]:
    """Group by timezone awareness and presence of the source column."""
    groups = defaultdict(list)
    for path in inputs.values():
        schema = pq.read_schema(path)
        fields = {field.name.lower(): field.type for field in schema}
        missing = (OHLCV | {"datetime"}) - fields.keys()
        if missing:
            raise ValueError(f"{path}: missing columns {', '.join(sorted(missing))}")
        timestamp = fields["datetime"]
        if not pa.types.is_timestamp(timestamp):
            raise ValueError(f"{path}: datetime must be a Parquet timestamp, got {timestamp}")
        groups[bool(timestamp.tz), "source" in fields].append(str(path))
    return groups


def stage_inputs(
    db: duckdb.DuckDBPyConnection,
    groups: dict[tuple[bool, bool], list[str]],
    staging: Path,
    start: pd.Timestamp = START,
    end: pd.Timestamp = END,
) -> None:
    """Scan all source files once, even if their row groups span several years."""
    scans = []
    params = []
    for (aware, has_source), paths in groups.items():
        timestamp_type = "TIMESTAMPTZ" if aware else "TIMESTAMP"
        source = "coalesce(source::VARCHAR, 'iex')" if has_source else "'iex'"
        scans.append(f"""
            SELECT file_map.hf_ticker, raw.datetime::TIMESTAMP AS datetime,
                   open, high, low, close, volume, {source} AS source, file_row_number
            FROM read_parquet(?, union_by_name = true, file_row_number = true,
                              hive_partitioning = false) raw
            JOIN file_map USING (filename)
            WHERE raw.datetime >= ?::{timestamp_type} AND raw.datetime < ?::{timestamp_type}
        """)
        params.extend([paths, start.to_pydatetime(), (end + DAY).to_pydatetime()])
    raw_scans = " UNION ALL ".join(scans)
    db.sql(f"""
        SELECT *, strftime(datetime, '%Y-%m') AS period FROM ({raw_scans})
    """, params=params).write_parquet(str(staging), compression="zstd", partition_by=["period"])


ENRICHED_BARS = """
    SELECT b.datetime, coalesce(i.ticker, b.hf_ticker) AS ticker, b.hf_ticker, i.cik, i.spell_id,
           b.open::DOUBLE AS open, b.high::DOUBLE AS high, b.low::DOUBLE AS low,
           b.close::DOUBLE AS close, b.volume::BIGINT AS volume, b.source
    FROM input_bars b
    LEFT JOIN bar_identity i ON b.hf_ticker = i.hf_ticker AND b.datetime::DATE = i.bar_date
"""

MONTH_BARS = f"""
    WITH input_bars AS (
        SELECT * FROM read_parquet(?, hive_partitioning = false)
        QUALIFY row_number() OVER (
            PARTITION BY hf_ticker, datetime ORDER BY file_row_number DESC
        ) = 1
    )
    {ENRICHED_BARS}
"""


def load_month(db: duckdb.DuckDBPyConnection, paths: list[str]) -> int:
    return db.execute(
        f"INSERT INTO bars_1m {MONTH_BARS} ORDER BY datetime, hf_ticker", [paths],
    ).fetchone()[0]


def build_snapshot(
    raw_dir: Path = DATA_DIR,
    ref_dir: Path = REF_DIR,
    output_dir: Path = OUTPUT_DIR,
    file_map: Path | None = None,
    memory_limit: str = "4GB",
) -> dict:
    refs = [ref_dir / name for name in REFERENCE_FILES]
    reference_stats = {path: path.stat() for path in refs}
    if file_map is not None:
        reference_stats[file_map] = file_map.stat()
    union = pd.read_csv(ref_dir / "membership_union.csv", dtype={"ticker": str, "hf_ticker": str})
    inputs = local_inputs(raw_dir, file_map, set(union["hf_ticker"].dropna()))
    input_stats = {path: path.stat() for path in inputs.values()}
    groups = input_groups(inputs)

    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".build-", dir=output_dir) as temporary:
        work = Path(temporary)
        snapshot = work / "snapshot"
        snapshot.mkdir()
        (snapshot / "bars_1m").mkdir()
        database = snapshot / "minutebars.duckdb"
        config = {
            "TimeZone": MARKET_TIMEZONE,
            "memory_limit": memory_limit,
            "threads": 4,
            "preserve_insertion_order": False,
            "partitioned_write_flush_threshold": 65536,
            "temp_directory": str(work / "spill"),
        }
        total_rows = 0
        partitions = 0
        with duckdb.connect(str(database), config=config) as db:
            db.execute(files("minutebars").joinpath("schema.sql").read_text(encoding="utf-8"))
            load_reference(db, ref_dir, union)
            db.register("file_map", pd.DataFrame({
                "hf_ticker": list(inputs),
                "filename": [str(path) for path in inputs.values()],
            }))
            staging = work / "incoming"
            stage_inputs(db, groups, staging)
            for month in pd.period_range(START, END, freq="M"):
                incoming = staging / f"period={month}"
                paths = sorted(str(path) for path in incoming.glob("*.parquet"))
                if not paths:
                    continue
                count = load_month(db, paths)
                start = month.start_time.to_pydatetime()
                stop = (month + 1).start_time.to_pydatetime()
                partition = snapshot / "bars_1m" / f"year={month.year}" / f"month={month.month:02d}"
                partition.mkdir(parents=True)
                target = partition / "bars.parquet"
                db.sql("""
                    SELECT * FROM bars_1m
                    WHERE datetime >= ? AND datetime < ?
                    ORDER BY datetime, hf_ticker
                """, params=[start, stop]).write_parquet(
                    str(target), compression="zstd", row_group_size=122880,
                )
                written = pq.read_metadata(target).num_rows
                if count != written:
                    raise RuntimeError(f"{month}: DuckDB has {count} rows, Parquet wrote {written}")
                shutil.rmtree(incoming)
                total_rows += count
                partitions += 1
                log.info("%s: %s bars", month, f"{count:,}")
        if not total_rows:
            raise ValueError("No bars found within the configured research window")

        for path, before in (reference_stats | input_stats).items():
            after = path.stat()
            if (before.st_mtime_ns, before.st_size, before.st_ino) != (
                after.st_mtime_ns, after.st_size, after.st_ino
            ):
                raise ValueError(f"Input changed during the build: {path}. Run the build again.")

        if file_map is None and local_inputs(raw_dir, None, set(union["hf_ticker"].dropna())) != inputs:
            raise ValueError(f"Local Parquet file list changed during the build: {raw_dir}")

        generation = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        manifest = {
            "database": f"{generation}/minutebars.duckdb",
            "parquet": f"{generation}/bars_1m",
            "rows": total_rows,
            "partitions": partitions,
            "input_files": len(inputs),
        }
        pointer = work / "current.json"
        pointer.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        snapshot.rename(output_dir / generation)
        pointer.replace(output_dir / "current.json")
    return manifest
