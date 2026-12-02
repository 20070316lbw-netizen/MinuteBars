# MinuteBars

下载标普 500 一分钟行情（HF Data Library Clean 版），写入 DuckDB 和每日 Parquet。

## 快速开始

在仓库目录下运行。先安装 [uv](https://docs.astral.sh/uv/getting-started/installation/)，再到 [HF Data Library](https://hfdatalibrary.com/pages/account) 申请 API Key。

```bash
uv sync --locked
export HF_API_KEY='你的密钥'
uv run minutebars update --tickers AAPL,MSFT  # 先试跑
uv run minutebars update                     # 回填全部标的，之后重复运行即可增量更新
```

结果写到 `data/live/`，数据库为 `minutebars.duckdb`，每日 Parquet 在 `bars_1m/`。
若导出中断，可用 `uv run minutebars sync-storage` 离线续跑。更多参数见 `uv run minutebars update --help`。
