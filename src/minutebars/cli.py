"""MinuteBars 命令行入口。"""

from __future__ import annotations

import logging
import sys
from datetime import datetime
from pathlib import Path

import click
import duckdb
from pyarrow import ArrowException

from .config import DATA_DIR, LOGS_DIR, REF_DIR, MissingApiKeyError
from .download import (
    BundleNotAvailableError,
    cmd_update,
    cmd_update_constituents,
    download_log,
)
from .live_storage import DATABASE, LIVE_DIR, open_live, setup_live, sync_live
from .storage import OUTPUT_DIR, build_snapshot
from .validate import cmd_validate

STORAGE_ERRORS = (OSError, ValueError, RuntimeError, duckdb.Error, ArrowException)


class ConsoleHandler(logging.StreamHandler):
    """终端用进度条显示逐个代码的状态，普通下载日志仍写入日志文件。"""

    def emit(self, record: logging.LogRecord) -> None:
        if record.name == download_log.name and self.stream.isatty():
            if record.levelno < logging.WARNING:
                return
            # 先结束进度行，再输出重试或错误信息。
            self.stream.write("\n")
        super().emit(record)


def _setup_logging() -> None:
    """为本次运行重新配置根日志。

    force=True 会重新绑定处理器，避免在测试或重复调用时写入上一次使用的标准输出。
    """
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(LOGS_DIR / f"run_{datetime.now():%Y%m%d_%H%M%S}.log"),
            ConsoleHandler(sys.stdout),
        ],
        force=True,
    )


@click.group()
@click.version_option("0.1.0", prog_name="minutebars")
def cli() -> None:
    """获取 HF Data Library 的标普 500 一分钟 OHLCV（Clean 版）。"""


@cli.command("update")
@click.option(
    "--full",
    is_flag=True,
    help="Re-download selected symbols and reconcile all dates in the window.",
)
@click.option(
    "--tickers", default="", help="Comma-separated HF tickers (default: all)."
)
@click.option(
    "--limit", type=click.IntRange(min=0), default=0, help="Consider at most N tickers."
)
@click.option(
    "--api-key",
    default=None,
    envvar="HF_API_KEY",
    help="HF API key (or set HF_API_KEY / HF_DATA_API_KEY).",
)
@click.option(
    "--bundle",
    is_flag=True,
    help="Use the HF website bundle download (currently unverified, see README).",
)
@click.option(
    "--through",
    type=click.DateTime(formats=["%Y-%m-%d"]),
    help="Inclusive end date. Defaults to today in New York.",
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=LIVE_DIR,
    show_default=True,
    help="Directory for the live database and daily Parquet.",
)
@click.option(
    "--memory-limit",
    default="4GB",
    show_default=True,
    help="DuckDB buffer memory limit.",
)
def update_cmd(
    full: bool,
    tickers: str,
    limit: int,
    api_key: str | None,
    bundle: bool,
    through: datetime | None,
    output_dir: Path,
    memory_limit: str,
) -> None:
    """下载行情并增量更新 DuckDB 和每日 Parquet。"""
    _setup_logging()
    try:
        raise SystemExit(
            cmd_update(
                full=full,
                tickers=tickers,
                limit=limit,
                api_key=api_key,
                bundle=bundle,
                through=through.date() if through is not None else None,
                output=output_dir,
                memory_limit=memory_limit,
            )
        )
    except (MissingApiKeyError, BundleNotAvailableError) as exc:
        logging.getLogger("minutebars").error(str(exc))
        raise SystemExit(2)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


@cli.command("sync-storage")
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=LIVE_DIR,
    show_default=True,
    help="Directory of an existing live database.",
)
@click.option(
    "--memory-limit",
    default="4GB",
    show_default=True,
    help="DuckDB buffer memory limit.",
)
def sync_storage_cmd(output_dir: Path, memory_limit: str) -> None:
    """离线处理待入库行情及待导出的 Parquet。"""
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
@click.option(
    "--with-prices",
    is_flag=True,
    help="Also run the incremental price update afterwards.",
)
@click.option(
    "--dry-run",
    is_flag=True,
    help="Read local snapshots only: rebuild the union in memory, print the diff, write nothing.",
)
@click.option(
    "--api-key",
    default=None,
    envvar="HF_API_KEY",
    help="HF API key, only needed together with --with-prices.",
)
def update_constituents_cmd(
    with_prices: bool, dry_run: bool, api_key: str | None
) -> None:
    """重新获取标普 500 历史快照并重算成分并集。"""
    _setup_logging()
    try:
        raise SystemExit(
            cmd_update_constituents(
                with_prices=with_prices, dry_run=dry_run, api_key=api_key
            )
        )
    except MissingApiKeyError as exc:
        logging.getLogger("minutebars").error(str(exc))
        raise SystemExit(2)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


@cli.command("validate")
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=LIVE_DIR,
    show_default=True,
    help="Directory of the live database.",
)
def validate_cmd(output_dir: Path) -> None:
    """报告本地行情覆盖范围和待写入进度。"""
    _setup_logging()
    try:
        raise SystemExit(cmd_validate(output_dir))
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc


@cli.command("build-storage")
@click.option(
    "--raw-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=DATA_DIR,
    show_default=True,
    help="Directory holding the local Parquet files.",
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=OUTPUT_DIR,
    show_default=True,
    help="Destination for generated storage snapshots.",
)
@click.option(
    "--file-map",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="CSV with hf_ticker,path for files whose names are not HF tickers.",
)
@click.option(
    "--memory-limit",
    default="4GB",
    show_default=True,
    help="DuckDB buffer memory limit.",
)
def build_storage_cmd(
    raw_dir: Path, output_dir: Path, file_map: Path | None, memory_limit: str
) -> None:
    """离线构建月度 Parquet 分区和 DuckDB 数据库。"""
    _setup_logging()
    try:
        result = build_snapshot(raw_dir, REF_DIR, output_dir, file_map, memory_limit)
    except STORAGE_ERRORS as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(
        f"{result['rows']:,} bars across {result['partitions']} monthly partitions"
    )
    click.echo(f"DuckDB: {output_dir / result['database']}")
    click.echo(f"Parquet: {output_dir / result['parquet']}")


def main() -> None:
    cli()


if __name__ == "__main__":
    main()
