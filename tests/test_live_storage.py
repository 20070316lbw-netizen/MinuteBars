"""使用模拟 HF 下载和真实的本地存储测试增量更新。"""

import shutil
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
from click.testing import CliRunner

from minutebars import download, live_storage
from minutebars.cli import cli
from minutebars.config import REF_DIR


def fake_transport(monkeypatch, bars):
    calls = []
    versions = {ticker: "v1" for ticker in bars}

    def download_file(session, ticker, api_key, path):
        calls.append(ticker)
        datetimes, prices = zip(*bars[ticker])
        pd.DataFrame({
            "datetime": pd.to_datetime(datetimes),
            "Open": prices, "High": prices, "Low": prices, "Close": prices,
            "Volume": [100] * len(prices), "source": "iex",
        }).to_parquet(path, index=False)
        return True, "test payload"

    monkeypatch.setattr(download, "download_file", download_file)
    monkeypatch.setattr(download, "fetch_symbols", lambda session: {
        ticker: {"last_modified": version, "size_bytes": 1000}
        for ticker, version in versions.items()
    })
    monkeypatch.setattr(download, "SLEEP_BETWEEN", 0)
    return calls, versions


def parquet_day(root: Path, day: str) -> Path:
    year, month, day = day.split("-")
    return root / "bars_1m" / f"year={year}" / f"month={month}" / f"day={day}" / "bars.parquet"


def invoke(runner, args):
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, (result.output, result.exception)


def test_update_redownloads_changed_symbols_and_only_exports_changed_days(tmp_path, monkeypatch):
    bars = {
        "AAPL": [("2022-03-07 09:30", 10.), ("2022-03-31 09:30", 12.), ("2022-04-01 09:30", 13.)],
        "MSFT": [("2022-03-31 09:30", 20.), ("2022-04-01 09:30", 21.)],
    }
    calls, versions = fake_transport(monkeypatch, bars)
    output = tmp_path / "live"
    cli_args = ["update", "--tickers", "AAPL,MSFT", "--api-key", "fake", "--output-dir", str(output)]
    runner = CliRunner()
    first = cli_args + ["--through", "2022-04-01"]
    invoke(runner, first)
    assert calls == ["AAPL", "MSFT"]
    original = parquet_day(output, "2022-03-07")
    untouched = parquet_day(output, "2022-04-01")
    original_stat, untouched_stat = original.stat(), untouched.stat()
    invoke(runner, first)
    assert calls == ["AAPL", "MSFT"]

    bars["AAPL"] = [
        ("2022-03-07 09:30", 99.), ("2022-03-31 09:30", 14.),
        ("2022-03-31 09:30", 15.), ("2022-04-04 09:30", 16.),
    ]
    versions["AAPL"] = "v2"
    second = cli_args + ["--through", "2022-04-04"]
    invoke(runner, second)
    assert calls == ["AAPL", "MSFT", "AAPL"]
    assert parquet_day(output, "2022-03-07").stat().st_ino == original_stat.st_ino
    revised = parquet_day(output, "2022-04-01")
    assert revised.stat().st_ino != untouched_stat.st_ino
    assert parquet_day(output, "2022-04-04").is_file()
    assert not list((output / "incoming").glob("*.parquet"))

    with duckdb.connect(str(output / live_storage.DATABASE), read_only=True) as db:
        assert db.sql("""
            SELECT hf_ticker, datetime::DATE, close
            FROM bars_1m ORDER BY hf_ticker, datetime
        """).fetchall() == [
            ("AAPL", date(2022, 3, 7), 10.), ("AAPL", date(2022, 3, 31), 15.),
            ("AAPL", date(2022, 4, 4), 16.), ("MSFT", date(2022, 3, 31), 20.),
            ("MSFT", date(2022, 4, 1), 21.),
        ]
        partitions = str(output / "bars_1m" / "year=*" / "month=*" / "day=*" / "*.parquet")
        assert db.sql("""
            SELECT count(*) FROM (
                SELECT * EXCLUDE (year, month, day) FROM read_parquet(?, hive_partitioning = true)
                EXCEPT ALL SELECT * FROM bars_1m
            )
        """, params=[partitions]).fetchone() == (0,)
        assert db.sql("FROM pending_exports").fetchall() == []

    unchanged = revised.stat().st_ino
    invoke(runner, second + ["--full"])
    assert calls[-2:] == ["AAPL", "MSFT"]
    assert revised.stat().st_ino == unchanged
    assert pd.read_parquet(original)["close"].tolist() == [99.]


def test_offline_resume_download_and_export_queues(tmp_path, monkeypatch):
    bars = {"AAPL": [("2022-03-07 09:30", 10.), ("2022-04-01 09:30", 11.)]}
    calls, _ = fake_transport(monkeypatch, bars)
    output = tmp_path / "live"
    runner = CliRunner()

    original_apply = live_storage.apply_month

    def stop_after_march(db, month, paths):
        if month.month == 4:
            raise OSError("interrupted during apply")
        original_apply(db, month, paths)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(live_storage, "apply_month", stop_after_march)
        result = runner.invoke(cli, [
            "update", "--tickers", "AAPL", "--through", "2022-04-01", "--api-key", "fake",
            "--output-dir", str(output),
        ])
        assert result.exit_code == 1
        assert "interrupted during apply" in result.output
    assert calls == ["AAPL"]
    assert (output / "incoming" / "AAPL.parquet").is_file()

    def stop_export(db, path, day):
        raise OSError("interrupted during export")

    sync_args = ["sync-storage", "--output-dir", str(output)]
    with monkeypatch.context() as interrupted:
        interrupted.setattr(live_storage, "export_day", stop_export)
        result = runner.invoke(cli, sync_args)
        assert result.exit_code == 1
        assert "interrupted during export" in result.output
    with duckdb.connect(str(output / live_storage.DATABASE), read_only=True) as db:
        assert db.sql("SELECT count(*) FROM bars_1m").fetchone() == (2,)
        assert db.sql("SELECT count(*) FROM pending_exports").fetchone() == (2,)

    invoke(runner, sync_args)
    assert calls == ["AAPL"]
    assert not list((output / "incoming").glob("*.parquet"))
    assert parquet_day(output, "2022-03-07").is_file()
    assert parquet_day(output, "2022-04-01").is_file()


def test_reference_refresh_reexports_only_affected_dates(tmp_path, monkeypatch):
    ref = tmp_path / "reference"
    shutil.copytree(REF_DIR, ref)
    monkeypatch.setattr(download, "REF_DIR", ref)
    output = tmp_path / "live"
    fake_transport(monkeypatch, {"AAPL": [("2022-03-07 09:30", 10.)]})
    assert download.cmd_update(tickers="AAPL", api_key="fake", through=date(2022, 3, 7), output=output) == 0

    path = ref / "ticker_cik_map.csv"
    frame = pd.read_csv(path, dtype={"cik": "Int64"})
    frame.loc[frame["ticker"] == "AAPL", "first_seen"] = "2022-03-08"
    frame.to_csv(path, index=False)
    with live_storage.open_live(output, "1GB") as db:
        live_storage.setup_live(db, ref)
        assert live_storage.sync_live(db, output) == (0, 1)
        assert db.sql("SELECT cik FROM bars_1m").fetchone() == (None,)
    assert pd.read_parquet(parquet_day(output, "2022-03-07"))["cik"].isna().all()


def test_unchanged_source_may_have_bars_beyond_previous_end():
    cutoff = date(2026, 11, 27)
    extended = date(2026, 12, 2)
    start = date(2022, 3, 7)
    version = ("v1", 1024)
    state = download.DownloadCheckpoint(*version, start, cutoff, cutoff, extended)
    assert download.replace_start(state, version, start, cutoff, False) is None
    assert download.replace_start(state, version, start, extended, False) == date(2026, 11, 21)


def test_download_progress_keeps_terminal_and_redirected_logs_readable(tmp_path, monkeypatch):
    bars = {
        "AAPL": [("2022-03-07 09:30", 10.)],
        "MSFT": [("2022-03-07 09:30", 20.)],
    }
    calls, _ = fake_transport(monkeypatch, bars)
    successful_download = download.download_file
    args = [
        "update", "--tickers", "AAPL,MSFT", "--through", "2022-03-07",
        "--api-key", "fake", "--output-dir", str(tmp_path / "live"),
    ]
    runner = CliRunner()
    monkeypatch.setattr("minutebars.cli.LOGS_DIR", tmp_path / "logs")

    def fail_msft(session, ticker, api_key, path):
        if ticker == "MSFT":
            return False, "HTTP 404"
        return successful_download(session, ticker, api_key, path)

    monkeypatch.setattr(download, "download_file", fail_msft)
    monkeypatch.setattr("click.testing._NamedTextIOWrapper.isatty", lambda self: True)
    failed = runner.invoke(cli, args)
    assert failed.exit_code == 1, (failed.output, failed.exception)
    assert "处理行情" in failed.output
    assert "2/2" in failed.output
    assert "ERROR [2/2] MSFT: HTTP 404" in failed.output
    assert "1 queued, 0 skipped, 1 failed" in failed.output
    assert "AAPL: queued from" not in failed.output
    assert any("AAPL: queued from" in log.read_text() for log in (tmp_path / "logs").glob("*.log"))

    monkeypatch.setattr(download, "download_file", successful_download)
    resumed = runner.invoke(cli, args)
    assert resumed.exit_code == 0, (resumed.output, resumed.exception)
    assert "2/2" in resumed.output
    assert "1 queued, 1 skipped, 0 failed" in resumed.output
    assert calls == ["AAPL", "MSFT"]

    def fail_auth(session, ticker, api_key, path):
        assert ticker == "AAPL"
        return False, "auth_error HTTP 401"

    monkeypatch.setattr(download, "download_file", fail_auth)
    auth_failed = runner.invoke(cli, [*args, "--full"])
    assert auth_failed.exit_code == 2, (auth_failed.output, auth_failed.exception)
    assert "auth_error HTTP 401" in auth_failed.output
    assert "1/2" in auth_failed.output
    assert "2/2" not in auth_failed.output

    monkeypatch.setattr("click.testing._NamedTextIOWrapper.isatty", lambda self: False)
    redirected = runner.invoke(cli, args)
    assert redirected.exit_code == 0, (redirected.output, redirected.exception)
    assert "处理行情" not in redirected.output
    assert "AAPL: remote file unchanged" in redirected.output
    assert "MSFT: remote file unchanged" in redirected.output
