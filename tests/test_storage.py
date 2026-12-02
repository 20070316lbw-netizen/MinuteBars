"""Exercise the offline CLI against the committed reference snapshots."""

import json
from datetime import datetime

import duckdb
import pandas as pd
from click.testing import CliRunner

from minutebars.cli import cli


def write_bars(path, timestamps, prices, *, utc=False, source=None):
    frame = pd.DataFrame({
        "datetime": pd.to_datetime(timestamps, utc=utc),
        "Open": prices, "High": prices, "Low": prices, "Close": prices,
        "Volume": [100] * len(prices),
    })
    if source is not None:
        frame["source"] = source
    frame.to_parquet(path, index=False)


def test_build_storage_offline(tmp_path, monkeypatch):
    monkeypatch.delenv("HF_API_KEY", raising=False)
    monkeypatch.delenv("HF_DATA_API_KEY", raising=False)
    raw = tmp_path / "input"
    raw.mkdir()
    output = tmp_path / "Ong's output"
    file_map = tmp_path / "map.csv"
    file_map.write_text(
        "hf_ticker,path\nFB,1326801.parquet\nFBHS,none.parquet\nAAPL,320193.parquet\n"
    )
    write_bars(raw / "1326801.parquet", [
        "2022-03-06 14:30", "2022-06-08 13:30", "2022-06-09 13:30",
        "2022-06-09 13:30", "2026-11-28 20:59", "2026-11-29 14:30",
    ], [1., 2., 3., 4., 5., 6.], utc=True, source="iex")
    write_bars(raw / "none.parquet", ["2022-03-07 09:30"], [10.])
    write_bars(raw / "320193.parquet", ["2022-06-09 09:30"], [11.])
    args = ["build-storage", "--raw-dir", str(raw), "--output-dir", str(output), "--file-map", str(file_map)]
    runner = CliRunner()
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, (result.output, result.exception)
    pointer = output / "current.json"
    manifest = json.loads(pointer.read_text())
    assert manifest["rows"] == 5
    assert manifest["partitions"] == 3

    with duckdb.connect(str(output / manifest["database"]), read_only=True) as db:
        rows = db.sql("""
            SELECT datetime, ticker, hf_ticker, cik, close, source FROM bars_1m
            ORDER BY datetime, ticker
        """).fetchall()
        assert rows == [
            (datetime(2022, 3, 7, 9, 30), "FBHS", "FBHS", None, 10., "iex"),
            (datetime(2022, 6, 8, 9, 30), "FB", "FB", 1326801, 2., "iex"),
            (datetime(2022, 6, 9, 9, 30), "AAPL", "AAPL", 320193, 11., "iex"),
            (datetime(2022, 6, 9, 9, 30), "META", "FB", 1326801, 4., "iex"),
            (datetime(2026, 11, 28, 15, 59), "META", "FB", 1326801, 5., "iex"),
        ]
        assert db.sql("SELECT count(*) FROM bars_1m_in_index").fetchone() == (5,)
        assert db.sql("SELECT ticker FROM companies_unmapped ORDER BY ticker").fetchall() == [
            ("FBHS",), ("MRO",), ("SBNY",)
        ]
        parquet = str(output / manifest["parquet"] / "year=*" / "month=*" / "*.parquet")
        assert db.sql("""
            SELECT year, month::INT, count(*) FROM read_parquet(?, hive_partitioning = true)
            GROUP BY ALL ORDER BY year, month::INT
        """, params=[parquet]).fetchall() == [(2022, 3, 1), (2022, 6, 3), (2026, 11, 1)]
        assert db.sql("""
            SELECT count(*) FROM (
                SELECT * FROM bars_1m EXCEPT ALL
                SELECT * EXCLUDE (year, month) FROM read_parquet(?, hive_partitioning = true)
            )
        """, params=[parquet]).fetchone() == (0,)

    original = pointer.read_text()
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, (result.output, result.exception)
    manifest_after = json.loads(pointer.read_text())
    assert manifest_after["rows"] == 5
    assert (output / manifest["database"]).is_file()
    assert pointer.read_text() != original

    before_failure = pointer.read_text()
    (raw / "none.parquet").write_text("invalid Parquet")
    result = runner.invoke(cli, args)
    assert result.exit_code == 1
    assert pointer.read_text() == before_failure


def test_snapshot_spells_split_at_thirty_absent_days(tmp_path):
    from minutebars.storage_reference import PRIMARY_SNAPSHOT, SECONDARY_SNAPSHOT, build_spells

    snapshots = pd.DataFrame({
        "date": ["2022-03-07", "2022-03-08", "2022-03-10", "2022-03-12", "2022-04-11"],
        "tickers": ["AAPL,MSFT", "MSFT", "AAPL,MSFT", "MSFT", "AAPL,MSFT"],
    })
    for name in (PRIMARY_SNAPSHOT, SECONDARY_SNAPSHOT):
        snapshots.to_csv(tmp_path / name, index=False)
    spells = build_spells(tmp_path, pd.DataFrame({"ticker": ["AAPL"]}))
    assert spells["spell_start"].tolist() == [pd.Timestamp("2022-03-07"), pd.Timestamp("2022-04-11")]
    assert spells.iloc[0]["spell_end"] == pd.Timestamp("2022-03-11")
    assert spells.iloc[1]["gap_days_prev"] == 30
