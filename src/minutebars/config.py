"""MinuteBars 使用的常量和路径。

原定研究窗口为 2022-03-07 至 2026-11-28，使用一分钟 OHLCV（Clean 版）。
自 2022-03-07 起，HF Data Library 的这批行情源自 IEX Exchange HIST，成交量约占全市场的 2–3%。
更早的行情来自 PiTrading 的全市场合并行情。选择该起始日以统一研究窗口内的数据来源。
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

# 研究窗口
START = pd.Timestamp("2022-03-07")
END = pd.Timestamp("2026-11-28")
MARKET_TIMEZONE = "America/New_York"

# 项目路径
# config.py 的 parents[2] 对应项目根目录。
ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data"
REF_DIR = DATA_DIR / "reference"
LOGS_DIR = ROOT / "logs"
STATE_PATH = ROOT / "state.json"
UNION_PATH = REF_DIR / "membership_union.csv"
SUMMARY_PATH = DATA_DIR / "summary.csv"
SOURCES_PATH = REF_DIR / "SOURCES.json"
HF_SYMBOLS_PATH = REF_DIR / "hf_symbols.json"

# HF Data Library 接口
API_BARS = "https://api.hfdatalibrary.com/v1/bars/{ticker}?version=clean"
API_SYMBOLS = "https://api.hfdatalibrary.com/v1/symbols"
HF_ACCOUNT_URL = "https://hfdatalibrary.com/pages/account"

MAX_RETRIES = 3
# 每账户每分钟最多下载 100 次，请求间隔设为 0.7 秒。
SLEEP_BETWEEN = 0.7

# 认证
#: 按优先级列出可配置 HF API Key 的环境变量。
API_KEY_ENV_VARS = ("HF_API_KEY", "HF_DATA_API_KEY")


class MissingApiKeyError(RuntimeError):
    """缺少 HF API Key 时抛出，状态为 blocked_no_api_key。"""


def resolve_api_key(explicit: str | None = None) -> str:
    """读取 HF API Key，缺失时抛出 MissingApiKeyError 并提示配置方法。

    依次读取显式参数（如 --api-key）、HF_API_KEY、HF_DATA_API_KEY。
    免费密钥有效期为 30 天，申请地址为 https://hfdatalibrary.com/pages/account。
    注册需填写姓名、邮箱、密码、机构、国家和角色，无需信用卡。
    """
    if explicit and explicit.strip():
        return explicit.strip()
    for var in API_KEY_ENV_VARS:
        value = os.environ.get(var, "").strip()
        if value:
            return value
    raise MissingApiKeyError(
        "HF_API_KEY is not set (status: blocked_no_api_key).\n"
        "HF Data Library downloads require a free API key.\n"
        f"Register at {HF_ACCOUNT_URL} (name, email, password, institution,\n"
        "country, role; no credit card). The key (hfd_...) is shown on your\n"
        "account page and expires every 30 days. Then either:\n"
        "  export HF_API_KEY='hfd_...'\n"
        "or pass --api-key 'hfd_...' to the command.\n"
        "Note: the HF website also offers S&P 500 / sector Parquet bundles on\n"
        "its Download page, but that page's bundle builder also requires a\n"
        "signed-in session (its /v1/download-token endpoint needs auth), so\n"
        "there is currently no verified no-key bulk-download URL. See\n"
        "download.py:download_bundle() for the TODO."
    )
