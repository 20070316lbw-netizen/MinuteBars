"""MinuteBars CLI: `minutebars update | update-constituents | validate`.

Entry points:
    minutebars update [--full] [--tickers AAPL,MSFT] [--limit N] [--api-key KEY]
    minutebars update-constituents [--with-prices] [--dry-run]
    minutebars validate
    python -m minutebars update-constituents   (same commands)

`update` is incremental by default: state.json records each ticker's last
bar and the remote file version, so unchanged files are skipped with zero
download and only new bars are merged locally. `--full` re-downloads all.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime
from pathlib import Path

import click

from .config import LOGS_DIR, MissingApiKeyError
from .download import BundleNotAvailableError, cmd_update, cmd_update_constituents
from .validate import cmd_validate


def _setup_logging() -> None:
    """(Re)configure root logging for this invocation.

    force=True matters: logging.basicConfig() is a no-op after the first
    call, which would leave handlers bound to a stale stdout (e.g. a
    previous click CliRunner capture) in tests and in `python -m` reuse.
    """
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(LOGS_DIR / f"run_{datetime.now():%Y%m%d_%H%M%S}.log"),
            logging.StreamHandler(sys.stdout),
        ],
        force=True,
    )


@click.group()
@click.version_option("0.1.0", prog_name="minutebars")
def cli() -> None:
    """S&P 500 1-minute OHLCV (Clean) from the HF Data Library."""


@cli.command("update")
@click.option("--full", is_flag=True, help="Ignore state.json, re-download everything.")
@click.option("--tickers", default="", help="Comma-separated HF tickers (default: all).")
@click.option("--limit", type=int, default=0, help="Download at most N tickers (testing).")
@click.option("--api-key", default=None, envvar="HF_API_KEY",
              help="HF API key (or set HF_API_KEY / HF_DATA_API_KEY).")
@click.option("--bundle", is_flag=True,
              help="Use the HF website bundle download (currently unverified, see README).")
def update_cmd(full: bool, tickers: str, limit: int, api_key: str | None, bundle: bool) -> None:
    """Incremental 1-minute price update (default mode)."""
    _setup_logging()
    try:
        raise SystemExit(cmd_update(full=full, tickers=tickers, limit=limit, api_key=api_key, bundle=bundle))
    except MissingApiKeyError as e:
        logging.getLogger("minutebars").error(str(e))
        raise SystemExit(2)
    except BundleNotAvailableError as e:
        logging.getLogger("minutebars").error(str(e))
        raise SystemExit(2)


@cli.command("update-constituents")
@click.option("--with-prices", is_flag=True,
              help="Also run the incremental price update afterwards.")
@click.option("--dry-run", is_flag=True,
              help="Read local snapshots only: rebuild the union in memory, print the diff, write nothing.")
@click.option("--api-key", default=None, envvar="HF_API_KEY",
              help="HF API key, only needed together with --with-prices.")
def update_constituents_cmd(with_prices: bool, dry_run: bool, api_key: str | None) -> None:
    """Re-fetch the S&P 500 point-in-time list and rebuild the union."""
    _setup_logging()
    try:
        raise SystemExit(cmd_update_constituents(with_prices=with_prices, dry_run=dry_run, api_key=api_key))
    except MissingApiKeyError as e:
        logging.getLogger("minutebars").error(str(e))
        raise SystemExit(2)


@cli.command("validate")
def validate_cmd() -> None:
    """Check local Parquet coverage vs the union; rewrite data/summary.csv."""
    _setup_logging()
    raise SystemExit(cmd_validate())


def main() -> None:
    cli()


if __name__ == "__main__":
    main()
