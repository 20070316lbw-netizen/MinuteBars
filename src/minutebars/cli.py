"""MinuteBars command-line entry points."""

from __future__ import annotations

import logging
import sys
from datetime import datetime
from pathlib import Path

import click
import duckdb
from pyarrow import ArrowException

from .config import DATA_DIR, LOGS_DIR, REF_DIR, MissingApiKeyError
from .download import BundleNotAvailableError, cmd_update, cmd_update_constituents
from .live_storage import DATABASE, LIVE_DIR, open_live, setup_live, sync_live
from .storage import OUTPUT_DIR, build_snapshot
from .validate import cmd_validate

STORAGE_ERRORS = (OSError, ValueError, RuntimeError, duckdb.Error, ArrowException)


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
@click.option("--full", is_flag=True, help="Re-download selected symbols and reconcile all dates in the window.")
@click.option("--tickers", default="", help="Comma-separated HF tickers (default: all).")
@click.option("--limit", type=click.IntRange(min=0), default=0, help="Consider at most N tickers.")
@click.option("--api-key", default=None, envvar="HF_API_KEY",
              help="HF API key (or set HF_API_KEY / HF_DATA_API_KEY).")
@click.option("--bundle", is_flag=True,
              help="Use the HF website bundle download (currently unverified, see README).")
@click.option("--through", type=click.DateTime(formats=["%Y-%m-%d"]),
              help="Inclusive end date. Defaults to today in New York.")
@click.option("--output-dir", type=click.Path(file_okay=False, path_type=Path),
              default=LIVE_DIR, show_default=True, help="Directory for the live database and daily Parquet.")
@click.option("--memory-limit", default="4GB", show_default=True, help="DuckDB buffer memory limit.")
def update_cmd(
    full: bool, tickers: str, limit: int, api_key: str | None, bundle: bool,
    through: datetime | None, output_dir: Path, memory_limit: str,
) -> None:
    """Download and incrementally update DuckDB and daily Parquet."""
    _setup_logging()
    try:
        raise SystemExit(cmd_update(
            full=full, tickers=tickers, limit=limit, api_key=api_key, bundle=bundle,
            through=through.date() if through is not None else None,
            output=output_dir, memory_limit=memory_limit,
        ))
    except (MissingApiKeyError, BundleNotAvailableError) as exc:
        logging.getLogger("minutebars").error(str(exc))
        raise SystemExit(2)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


@cli.command("sync-storage")
@click.option("--output-dir", type=click.Path(file_okay=False, path_type=Path),
              default=LIVE_DIR, show_default=True, help="Directory of an existing live database.")
@click.option("--memory-limit", default="4GB", show_default=True, help="DuckDB buffer memory limit.")
def sync_storage_cmd(output_dir: Path, memory_limit: str) -> None:
    """Apply queued downloads and Parquet exports offline."""
    _setup_logging()
    if not (output_dir / DATABASE).is_file():
        raise click.ClickException(f"No live database in {output_dir}")
    try:
        with open_live(output_dir, memory_limit) as db:
            setup_live(db, REF_DIR)
            sync_live(db, output_dir)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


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
    except MissingApiKeyError as exc:
        logging.getLogger("minutebars").error(str(exc))
        raise SystemExit(2)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


@cli.command("validate")
@click.option("--output-dir", type=click.Path(file_okay=False, path_type=Path),
              default=LIVE_DIR, show_default=True, help="Directory of the live database.")
def validate_cmd(output_dir: Path) -> None:
    """Report local price coverage and pending writes."""
    _setup_logging()
    try:
        raise SystemExit(cmd_validate(output_dir))
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


@cli.command("build-storage")
@click.option("--raw-dir", type=click.Path(exists=True, file_okay=False, path_type=Path),
              default=DATA_DIR, show_default=True, help="Directory holding the local Parquet files.")
@click.option("--output-dir", type=click.Path(file_okay=False, path_type=Path),
              default=OUTPUT_DIR, show_default=True, help="Destination for generated storage snapshots.")
@click.option("--file-map", type=click.Path(exists=True, dir_okay=False, path_type=Path),
              help="CSV with hf_ticker,path for files whose names are not HF tickers.")
@click.option("--memory-limit", default="4GB", show_default=True, help="DuckDB buffer memory limit.")
def build_storage_cmd(raw_dir: Path, output_dir: Path, file_map: Path | None, memory_limit: str) -> None:
    """Build monthly Parquet partitions and a DuckDB database offline."""
    _setup_logging()
    try:
        result = build_snapshot(raw_dir, REF_DIR, output_dir, file_map, memory_limit)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"{result['rows']:,} bars across {result['partitions']} monthly partitions")
    click.echo(f"DuckDB: {output_dir / result['database']}")
    click.echo(f"Parquet: {output_dir / result['parquet']}")


def main() -> None:
    cli()


if __name__ == "__main__":
    main()
