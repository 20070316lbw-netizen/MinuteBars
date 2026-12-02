#!/usr/bin/env python3
"""用已配置的 HF 连接器下载标普 500 一分钟行情。

本脚本用于 2026-12-01 的一次性批量下载。日常下载使用 `minutebars update`。
连接器助手位于 ~/workspace/custom-connectors/custom.hfdatalibrary/bin/hf_bars.py。
助手通过 authd 提供的凭据代理发起请求。此脚本只调用助手，并解析退出码及标准错误中的 HTTP 状态码。

每个代码使用助手下载 Clean 版 Parquet。若存在已验证的 /tmp/AAPL_test.parquet，
AAPL 会直接复用该文件（8,310,160 字节、447,074 行）。
使用 incremental.merge_append 排除早于首次纳入日的行情，再按时间去重、排序并写入
data/<HF_TICKER>.parquet。每处理 25 个代码及任务结束时保存 state.json。
远端文件版本未变且本地已有 Parquet 时，续跑会跳过该代码。

HF 每分钟最多允许 100 次下载，因此请求间隔为 0.7 秒，每个代码最多尝试 3 次。
HTTP 401 或 403 会立即停止并保存进度，以状态码 2 退出。
HTTP 429 按 Retry-After 等待（默认 60 秒），HTTP 404 记录失败后跳过。
其他错误按尝试次数乘以 5 秒延迟重试。

在项目根目录运行，可先指定少数代码试跑：
    .venv/bin/python scripts/download_via_connector.py [--limit N] [--tickers A,MSFT] [--full]
    nohup .venv/bin/python scripts/download_via_connector.py > logs/download_via_connector_nohup.log 2>&1 &
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

# 项目路径
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from minutebars import incremental  # noqa: E402
from minutebars.config import DATA_DIR, HF_SYMBOLS_PATH, LOGS_DIR, STATE_PATH, UNION_PATH  # noqa: E402
from minutebars.constituents import union_sha256  # noqa: E402

HELPER = Path.home() / "workspace/custom-connectors/custom.hfdatalibrary/bin/hf_bars.py"
AAPL_REUSE = Path("/tmp/AAPL_test.parquet")
SLEEP_BETWEEN = 0.7
MAX_RETRIES = 3

log = logging.getLogger("download_via_connector")


def setup_logging() -> Path:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = LOGS_DIR / f"download_via_connector_{stamp}.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(log_path), logging.StreamHandler(sys.stdout)],
        force=True,
    )
    return log_path


def parse_http_code(stderr: str) -> int | None:
    m = re.search(r"HTTP (\d{3})", stderr or "")
    return int(m.group(1)) if m else None


def parse_retry_after(stderr: str, default: int = 60) -> int:
    m = re.search(r"Retry-After[:\s]+(\d+)", stderr or "")
    return int(m.group(1)) if m else default


def download_one(ticker: str, tmp: Path) -> tuple[bool, str, int | None]:
    """通过连接器助手下载单个代码，返回成功状态、详情和 HTTP 状态码。"""
    if ticker == "AAPL" and AAPL_REUSE.exists():
        shutil.copyfile(AAPL_REUSE, tmp)
        return True, f"reused /tmp/AAPL_test.parquet ({AAPL_REUSE.stat().st_size} bytes)", None
    last_err, last_code = "", None
    for attempt in range(1, MAX_RETRIES + 1):
        if tmp.exists():
            tmp.unlink()
        try:
            proc = subprocess.run(
                [sys.executable, str(HELPER), "bars", ticker, "--version", "clean", "--out", str(tmp)],
                capture_output=True, text=True, timeout=300,
            )
        except subprocess.TimeoutExpired:
            last_err = "helper timed out after 300s"
            log.warning("%s attempt %d: %s", ticker, attempt, last_err)
            time.sleep(5 * attempt)
            continue
        code = parse_http_code(proc.stderr)
        last_code = code
        if proc.returncode == 0 and tmp.exists() and tmp.stat().st_size > 0:
            try:
                pd.read_parquet(tmp, columns=["datetime"])
            except Exception as e:  # Parquet 校验失败后重试。
                last_err = f"bad parquet: {e}"
                tmp.unlink(missing_ok=True)
                log.warning("%s attempt %d: %s", ticker, attempt, last_err)
                time.sleep(5 * attempt)
                continue
            return True, (proc.stdout or "").strip() or f"{tmp.stat().st_size} bytes", None
        detail = (proc.stderr or proc.stdout or "").strip()[:300]
        if code in (401, 403):
            return False, f"auth_error HTTP {code}: {detail}", code
        if code == 404:
            return False, f"HTTP 404: no such ticker in HF", code
        if code == 429:
            wait = parse_retry_after(proc.stderr)
            log.warning("%s rate-limited (429), waiting %ss", ticker, wait)
            time.sleep(wait)
            last_err = f"HTTP 429 (waited {wait}s)"
            continue
        last_err = f"HTTP {code}: {detail}" if code else f"helper exit {proc.returncode}: {detail}"
        log.warning("%s attempt %d: %s", ticker, attempt, last_err)
        time.sleep(5 * attempt)
    return False, last_err, last_code


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=0, help="only first N HF tickers")
    ap.add_argument("--tickers", default="", help="comma-separated HF tickers to run")
    ap.add_argument("--full", action="store_true", help="ignore state.json, re-download everything")
    ap.add_argument("--sleep", type=float, default=SLEEP_BETWEEN)
    args = ap.parse_args()

    log_path = setup_logging()
    log.info("driver start: root=%s log=%s full=%s limit=%d tickers=%s",
             ROOT, log_path, args.full, args.limit, args.tickers or "-")
    if not HELPER.exists():
        log.error("connector helper not found: %s", HELPER)
        return 2

    union = pd.read_csv(UNION_PATH)
    state = incremental.load_state(STATE_PATH)
    remote = {s["ticker"]: s for s in json.loads(HF_SYMBOLS_PATH.read_text())["symbols"]}
    floors = incremental.floors_from_union(union)
    wanted = sorted(floors)
    if args.tickers:
        want = [t.strip() for t in args.tickers.split(",") if t.strip()]
        wanted = [t for t in wanted if t in want]
    if args.limit:
        wanted = wanted[: args.limit]
    log.info("tickers to consider: %d unique HF files", len(wanted))

    results: dict[str, dict] = {}
    failed: list[dict] = []
    auth_error: str | None = None
    try:
        for i, t in enumerate(wanted, 1):
            out = DATA_DIR / f"{t}.parquet"
            tmp = DATA_DIR / f"{t}.parquet.tmp"
            lmax, lrows = incremental.local_max(out)
            st = state["tickers"].get(t, {})
            rem = remote.get(t, {})
            if not args.full and incremental.should_skip(lmax, st, rem):
                results[t] = {"status": "skipped_unchanged", "detail": f"{lrows} rows, max {lmax}"}
                log.info("[%d/%d] %s: skipped_unchanged - %s", i, len(wanted), t, results[t]["detail"])
                continue
            ok, detail, code = download_one(t, tmp)
            if not ok:
                if code in (401, 403):
                    auth_error = detail
                    results[t] = {"status": "auth_error", "detail": detail}
                    log.error("Authentication failed, stopping. %s", detail)
                    break
                results[t] = {"status": "failed", "detail": detail}
                failed.append({"ticker": t, "detail": detail})
                log.info("[%d/%d] %s: failed - %s", i, len(wanted), t, detail)
                time.sleep(args.sleep)
                continue
            floor = incremental.window_floor(floors[t])
            total, n_new, dmin, dmax = incremental.merge_append(out, tmp, floor, None if args.full else lmax)
            state["tickers"][t] = {
                "last_bar": dmax.isoformat() if pd.notna(dmax) else None,
                "rows": int(total),
                "remote_last_modified": rem.get("last_modified"),
                "remote_size_bytes": rem.get("size_bytes"),
                "status": "ok",
            }
            results[t] = {"status": "ok", "detail": f"{total} rows (+{n_new} new), {dmin}..{dmax}"}
            log.info("[%d/%d] %s: ok - %s", i, len(wanted), t, results[t]["detail"])
            if i % 25 == 0:
                state["union_sha256"] = union_sha256(union)
                incremental.save_state(state, STATE_PATH)
                log.info("state checkpoint saved after %d tickers", i)
            time.sleep(args.sleep)
    except KeyboardInterrupt:
        log.warning("interrupted by user; saving state before exit")
    finally:
        state["union_sha256"] = union_sha256(union)
        incremental.save_state(state, STATE_PATH)
        out_json = LOGS_DIR / "download_via_connector_results.json"
        out_json.write_text(json.dumps(
            {"ran_at": datetime.now(timezone.utc).isoformat(), "results": results,
             "failed": failed, "auth_error": auth_error}, indent=2))
        log.info("results written to %s", out_json)

    ok_n = sum(1 for v in results.values() if v["status"] in ("ok", "skipped_unchanged"))
    log.info("done: %d ok/skipped, %d failed, %d attempted, log=%s", ok_n, len(failed), len(results), log_path)
    if failed:
        log.info("failed tickers: %s", [f["ticker"] for f in failed])
    return 2 if auth_error else 0


if __name__ == "__main__":
    raise SystemExit(main())
