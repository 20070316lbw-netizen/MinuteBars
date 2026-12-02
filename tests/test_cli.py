"""Tests for MinuteBars: constituents parsing + incremental state.

No network, no API key. The only test that touches the real repo data is
the --dry-run CLI test, which is read-only by design.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
from click.testing import CliRunner

from minutebars import incremental
from minutebars.cli import cli
from minutebars.constituents import build_union, norm


# ------------------------------------------------------------------ fixtures
def _write_ref_dir(tmp_path: Path) -> Path:
    """Minimal reference dir: 2 tickers at start, NVDA joins 2022-06-01."""
    ref = tmp_path / "ref"
    ref.mkdir()
    fja = pd.DataFrame(
        {
            "date": ["2022-03-01", "2022-06-01"],
            "tickers": ["AAPL,MSFT", "AAPL,MSFT,NVDA"],
        }
    )
    fja.to_csv(ref / "sp500_historical_components.csv", index=False)
    chi = pd.DataFrame(
        {
            "date": ["2022-03-07", "2022-06-01", "2026-11-28"],
            "tickers": ["AAPL,MSFT", "AAPL,MSFT,NVDA", "AAPL,MSFT,NVDA"],
        }
    )
    chi.to_csv(ref / "sp500_historical_components_chinobing.csv", index=False)
    (ref / "hf_symbols.json").write_text(json.dumps(
        {"count": 3, "symbols": [
            {"ticker": "AAPL", "size_bytes": 1000, "last_modified": "2026-11-28T00:00:00Z"},
            {"ticker": "MSFT", "size_bytes": 1000, "last_modified": "2026-11-28T00:00:00Z"},
            {"ticker": "NVDA", "size_bytes": 1000, "last_modified": "2026-11-28T00:00:00Z"},
        ]}
    ))
    return ref


# ------------------------------------------------------------------ constituents
def test_norm():
    assert norm("BF.B") == "BF-B"
    assert norm("RVTY (Previously PKI)") == "RVTY"
    assert norm("  AAPL ") == "AAPL"


def test_build_union_small(tmp_path):
    ref = _write_ref_dir(tmp_path)
    df, info = build_union(ref, start=pd.Timestamp("2022-03-07"), end=pd.Timestamp("2026-11-28"))
    assert info["union_size"] == 3
    assert info["in_hf"] == 3
    by_ticker = df.set_index("ticker")
    assert by_ticker.loc["NVDA", "first_seen"] == "2022-06-01"
    assert by_ticker.loc["NVDA", "last_seen"] == "2026-11-28"
    assert not by_ticker.loc["NVDA", "in_index_at_start_2022_03_07"]
    assert bool(by_ticker.loc["NVDA", "in_index_at_end_2026_11_28"])
    assert by_ticker.loc["AAPL", "first_seen"] == "2022-03-07"
    assert bool(by_ticker.loc["AAPL", "in_index_at_start_2022_03_07"])


def test_floors_from_union_new_joiner_only_backfilled_from_join_date(tmp_path):
    ref = _write_ref_dir(tmp_path)
    df, _ = build_union(ref, start=pd.Timestamp("2022-03-07"), end=pd.Timestamp("2026-11-28"))
    floors = incremental.floors_from_union(df)
    assert floors["NVDA"] == pd.Timestamp("2022-06-01")
    assert floors["AAPL"] == pd.Timestamp("2022-03-07")


# ------------------------------------------------------------------ incremental state
def test_should_skip_only_when_remote_unchanged():
    entry = {"remote_last_modified": "2026-11-28T00:00:00Z", "remote_size_bytes": 1000}
    remote = {"last_modified": "2026-11-28T00:00:00Z", "size_bytes": 1000}
    assert incremental.should_skip(pd.Timestamp("2026-11-28 15:59"), entry, remote) is True
    assert incremental.should_skip(pd.Timestamp("2026-11-28 15:59"), entry,
                                   {"last_modified": "2026-11-29T00:00:00Z", "size_bytes": 1001}) is False
    assert incremental.should_skip(None, entry, remote) is False  # no local file


def test_merge_append_only_adds_newer_bars(tmp_path):
    out = tmp_path / "AAPL.parquet"
    old = pd.DataFrame({
        "datetime": pd.to_datetime(["2022-03-07 09:30", "2022-03-07 09:31"]),
        "Open": [150.0, 150.5], "High": [151.0, 151.0],
        "Low": [149.0, 150.0], "Close": [150.5, 150.8], "Volume": [100, 120],
    })
    old.to_parquet(out, index=False)
    tmp = tmp_path / "AAPL.parquet.tmp"
    new = pd.DataFrame({
        "datetime": pd.to_datetime(["2022-03-07 09:30", "2022-03-07 09:31",
                                    "2022-03-08 09:30", "2022-03-08 09:31"]),
        "Open": [150.0, 150.5, 151.0, 151.2], "High": [151.0, 151.0, 151.5, 151.6],
        "Low": [149.0, 150.0, 150.9, 151.0], "Close": [150.5, 150.8, 151.2, 151.4],
        "Volume": [100, 120, 130, 140],
    })
    new.to_parquet(tmp, index=False)
    total, n_new, dmin, dmax = incremental.merge_append(
        out, tmp, floor=pd.Timestamp("2022-03-07"), local_max_dt=pd.Timestamp("2022-03-07 09:31")
    )
    assert (total, n_new) == (4, 2)
    assert dmax == pd.Timestamp("2022-03-08 09:31")
    assert not tmp.exists()


def test_state_roundtrip(tmp_path):
    state_path = tmp_path / "state.json"
    state = incremental.load_state(state_path)
    assert state["version"] == 1 and state["tickers"] == {}
    state["tickers"]["AAPL"] = {"last_bar": "2026-11-28T15:59:00", "rows": 100, "status": "ok"}
    incremental.save_state(state, state_path)
    assert incremental.load_state(state_path)["tickers"]["AAPL"]["rows"] == 100


# ------------------------------------------------------------------ CLI (no network, no key)
def test_update_without_api_key_fails_with_blocked_status(monkeypatch):
    monkeypatch.delenv("HF_API_KEY", raising=False)
    monkeypatch.delenv("HF_DATA_API_KEY", raising=False)
    result = CliRunner().invoke(cli, ["update"])
    assert result.exit_code == 2
    assert "blocked_no_api_key" in result.output


def test_update_constituents_dry_run_readonly():
    result = CliRunner().invoke(cli, ["update-constituents", "--dry-run"])
    assert result.exit_code == 0, result.output
    assert "dry-run" in result.output
    assert "604" in result.output  # committed union size, 2022-03-07..2026-11-28
    assert "new union tickers (0)" in result.output


def test_cli_help_lists_commands():
    result = CliRunner().invoke(cli, ["--help"])
    assert result.exit_code == 0
    for cmd in ("update", "update-constituents", "validate", "build-storage"):
        assert cmd in result.output


def test_merge_append_includes_last_day_and_deduplicates_first_load(tmp_path):
    out = tmp_path / "AAPL.parquet"
    downloaded = tmp_path / "download.parquet"
    pd.DataFrame({
        "datetime": pd.to_datetime([
            "2022-03-07 14:30", "2022-03-07 14:30", "2022-03-08 14:30",
        ], utc=True),
        "close": [10.0, 11.0, 12.0],
    }).to_parquet(downloaded, index=False)
    result = incremental.merge_append(
        out, downloaded, pd.Timestamp("2022-03-07"), None, end=pd.Timestamp("2022-03-07")
    )
    assert result[:2] == (1, 1)
    assert result[2:] == (pd.Timestamp("2022-03-07 09:30"),) * 2
    assert pd.read_parquet(out)["close"].tolist() == [11.0]
