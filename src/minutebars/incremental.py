"""日期转换及旧版按代码存储的增量更新工具。

旧的下载脚本使用 state.json 保存每个代码的远端文件版本。
版本由公开接口 /v1/symbols 的 last_modified 和 size_bytes 组成。
HF 接口返回单个代码的完整历史。旧流程跳过版本未变的文件，
对新下载的文件在本地裁剪，并追加时间晚于本地最新记录的行情。
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from .config import END, MARKET_TIMEZONE, START, STATE_PATH

STATE_VERSION = 1


def load_state(state_path: Path = STATE_PATH) -> dict:
    if state_path.exists():
        try:
            return json.loads(state_path.read_text())
        except Exception:
            pass  # 进度文件无法读取时从空状态开始。
    return {
        "version": STATE_VERSION,
        "window": {"start": "2022-03-07", "end": "2026-11-28"},
        "updated_at": None,
        "union_sha256": None,
        "tickers": {},
    }


def save_state(state: dict, state_path: Path = STATE_PATH) -> None:
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, indent=2))


def valid_parquet(path: Path) -> bool:
    try:
        pd.read_parquet(path, columns=["datetime"])
        return True
    except Exception:
        return False


def market_datetimes(values: pd.Series) -> pd.Series:
    dates = pd.to_datetime(values)
    if dates.dt.tz is not None:
        dates = dates.dt.tz_convert(MARKET_TIMEZONE).dt.tz_localize(None)
    return dates


def local_max(path: Path) -> tuple[pd.Timestamp | None, int]:
    """返回本地 Parquet 的最新时间与行数，无数据时返回 (None, 0)。"""
    try:
        df = pd.read_parquet(path, columns=["datetime"])
        dates = market_datetimes(df["datetime"])
    except (OSError, ValueError, TypeError, KeyError):
        return None, 0
    if not dates.notna().any():
        return None, 0
    return dates.max(), len(df)


def should_skip(
    local_max_dt: pd.Timestamp | None,
    state_entry: dict,
    remote_entry: dict,
) -> bool:
    """远端文件版本未变且本地已有行情时返回 True。"""
    return bool(
        local_max_dt is not None
        and state_entry.get("remote_last_modified")
        and state_entry.get("remote_last_modified") == remote_entry.get("last_modified")
        and state_entry.get("remote_size_bytes") == remote_entry.get("size_bytes")
    )


def merge_append(
    out: Path,
    tmp: Path,
    floor: pd.Timestamp,
    local_max_dt: pd.Timestamp | None,
    end: pd.Timestamp = END,
) -> tuple[int, int, pd.Timestamp, pd.Timestamp]:
    """将刚下载的完整历史合并到本地的按代码文件。

    仅追加晚于本地最新时间的行情，按时间去重，并舍弃早于 floor 的记录。
    返回总行数、新增行数、最早时间和最新时间。
    """
    new = pd.read_parquet(tmp)
    new["datetime"] = market_datetimes(new["datetime"])
    stop = end.normalize() + pd.Timedelta(days=1)
    new = new.loc[(new["datetime"] >= floor) & (new["datetime"] < stop)]
    new = new.drop_duplicates(subset=["datetime"], keep="last")
    if local_max_dt is not None and out.exists():
        old = pd.read_parquet(out)
        old["datetime"] = market_datetimes(old["datetime"])
        fresh = new.loc[new["datetime"] > local_max_dt]
        merged = pd.concat([old, fresh]).drop_duplicates(subset=["datetime"], keep="last")
        n_new = len(fresh)
    else:
        merged, n_new = new, len(new)
    merged = merged.sort_values("datetime")
    with TemporaryDirectory(prefix=".bars-", dir=out.parent) as work:
        staged = Path(work) / out.name
        merged.to_parquet(staged, index=False)
        staged.replace(out)
    tmp.unlink(missing_ok=True)
    dts = merged["datetime"]
    return len(merged), n_new, dts.min(), dts.max()


def floors_from_union(union: pd.DataFrame) -> dict[str, pd.Timestamp]:
    """计算每个 HF 文件对应代码的最早成分纳入日。

    一个 HF 文件可对应成分并集中的多个代码，例如 FB 和 META 共用 FB 文件。
    取最早纳入日作为下载下界，新纳入代码从其首次纳入日开始回填。
    """
    floors: dict[str, pd.Timestamp] = {}
    for _, r in union.iterrows():
        ht = r["hf_ticker"] if isinstance(r["hf_ticker"], str) and r["hf_ticker"] else ""
        if not ht:
            continue
        fs = pd.Timestamp(r["first_seen"])
        floors[ht] = min(floors.get(ht, fs), fs)
    return floors


def window_floor(floor: pd.Timestamp, start: pd.Timestamp = START) -> pd.Timestamp:
    """下载下界不得早于项目研究窗口的起始日。"""
    return max(start, floor)
