# MinuteBars

S&P 500 1-minute OHLCV (Clean) from the [HF Data Library](https://hfdatalibrary.com),
with incremental updates and a point-in-time constituents list kept in the repo.

## 口径 (scope, agreed 2026-12-01)

| 项目 | 口径 |
|---|---|
| 标的 | S&P 500 成分股并集：2022-03-07 当天成分 + 到 2026-11-28 期间所有新加入的公司，共 **604 个代码**（`data/reference/membership_union.csv`），其中 536 个在 HF 库内，4 个走旧代码（如 FB→META），64 个不在 HF 库内（见 `status` / `missing_reason` 列） |
| 时间 | **2022-03-07 至 2026-11-28**，1 分钟 OHLCV，Clean 版 |
| 数据源 | HF Data Library，2022-03-07 之后全部来自 IEX Exchange HIST（IEX-only，约全市场成交量的 2–3%，是参考价不是全市场合并行情）。刻意从 2022-03-07 起，就是为了避开 2022-03-07 之前 PiTrading 合并行情的数据源断点，全程一个口径 |
| 用途 | 学术研究。HF 数据 CC BY 4.0，仅供学术研究，不可用于交易 |

## 快速开始

```bash
# 1. 安装 uv（官方脚本，装到 ~/.local/bin）
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"

# 2. 同步依赖（生成 .venv/）
uv sync

# 3. 看帮助
uv run minutebars --help

# 4. 注册免费 HF API Key（30 天过期，需定期换）
#    https://hfdatalibrary.com/pages/account
export HF_API_KEY='hfd_...'

# 5. 增量更新价格数据（默认就是增量）
uv run minutebars update
```

### 新数据的默认存储

`update` 可在空目录从头回填，默认拉到纽约当地当天。要固定研究窗，
可以用 `--through 2026-11-28`，或用 `--tickers AAPL,MSFT` 先试跑。

| 路径 | 用途 |
|---|---|
| `data/live/minutebars.duckdb` | 查询所用的 DuckDB 实体表、身份参考表及下载与导出进度 |
| `data/live/bars_1m/year=YYYY/month=MM/day=DD/bars.parquet` | 每个有行情的交易日一个 ZSTD 文件 |
| `data/live/incoming/` | 待入库的临时行情，有断点时可离线接着写 |

HF 的 `/v1/symbols` 提供每个文件的更新时间和大小。文件版本相同时可以跳过下载。
HF 行情接口对发生变化的代码返回整份历史，不能按日期请求。首次保存窗口内的行情，
此后只在本地处理新数据和上次最后一条行情起往前 7 个自然日的重叠区间。
窗口内更早的修订可用 `--full` 重对齐。DuckDB 按 `(hf_ticker, datetime)`
更新新增、修订和删除的分钟线，Parquet 只改动受影响的交易日。

下载、写库和导出都可重试。DuckDB 先提交每批入库及待导出的日期，再逐日原子替换
Parquet 文件。如果中断，数据库可能暂时领先于 Parquet，`sync-storage` 可从进度
继续写。正常 `update` 也会清理未完成的任务。日期范围按纽约时间处理，
成分区间和 CIK 取决于仓库参考数据的日期覆盖，超出覆盖的行情仍保存在 `bars_1m`。

## 命令

```bash
uv run minutebars update [--full] [--tickers AAPL,MSFT] [--limit N] [--through YYYY-MM-DD]
# 首次全量，后续增量。可用 --output-dir 将行情写到其他目录。

uv run minutebars sync-storage [--output-dir PATH]
# 离线处理已下载的队列和待导出的每日 Parquet。

uv run minutebars validate [--output-dir PATH]
# 离线核对本地覆盖范围及待写入进度，输出 data/summary.csv。

uv run minutebars update-constituents [--with-prices] [--dry-run]
# 根据新快照重算成分并集。--dry-run 使用本地快照，--with-prices 随后更新价格。
```

两种存储用相同的行情 schema。直接查每日 Parquet 时使用
`read_parquet('data/live/bars_1m/year=*/month=*/day=*/*.parquet', hive_partitioning = true)`。

## 从已有本地分钟线构建独立快照

```bash
uv sync --locked
uv run minutebars build-storage
# 原始行情放在其他目录时
uv run minutebars build-storage --raw-dir /path/to/minute-bars --output-dir /path/to/storage
```

`build-storage` 全程离线。仓库下载器生成的 `<HF_TICKER>.parquet` 可以直接读。
已有文件按 CIK 命名时，用 `--file-map /path/to/files.csv` 指定每个文件对应的 HF 代码。
CSV 列为 `hf_ticker,path`，相对路径从 `--raw-dir` 解析。每个代码对应一个独立文件，
例如 `AAPL,320193.parquet` 或 `FBHS,none.parquet`。如果一个文件混有不同 HF 代码，
请先按原始代码拆开。多个证券可以属于同一个 CIK。

默认输出到 `data/storage/`。命令打印本次 DuckDB 和 Parquet 的路径，
`current.json` 记录当前一批的相对路径、行数和分区数。数据库是可独立打开的
`minutebars.duckdb`，Parquet 路径为 `bars_1m/year=YYYY/month=MM/bars.parquet`，
每个月一个 ZSTD 文件。构建先通读原始行情一次，再按月写入 DuckDB 并导出 Parquet。
默认 DuckDB 缓冲区上限为 4 GB，可用 `--memory-limit 2GB` 等参数调整。
每次运行全量重建本地查询快照，成功后切换 `current.json`。旧批次保留，
不再使用时可以手动清理。构建需要同时容纳新输出和临时文件的可用磁盘空间。

| 表或视图 | 内容 |
|---|---|
| `bars_1m` | 研究窗口内全部可用分钟线，以 `(hf_ticker, datetime)` 去重，保留 OHLCV 和 `source` |
| `bars_1m_in_index` | 已关联到历史成分区间的分钟线 |
| `companies` / `companies_unmapped` | 已知 CIK 的公司，以及当前参考数据查不到 CIK 的代码 |
| `ticker_map` | 参考表中可用的 ticker、CIK 和观测日期边界 |
| `membership_spells` | 由历史快照推导的连续成分区间，包含上下界和 `needs_review` |

`datetime` 统一为纽约本地交易时间。有时区的输入先转换；无时区的输入按纽约时间读取。
`hf_ticker` 是文件来源代码，`ticker` 优先使用行情当日能唯一匹配的历史成分代码。
找不到确认的 CIK 时保留 `NULL`。成分区间以 chinobing 快照为主，对该来源在窗口内
完全缺失的代码用 fja05680 快照补充，少于 30 个自然日的缺口合并。
CIK 匹配受已提交参考表的日期覆盖限制。

在输出的 DuckDB 中，可以直接按 CIK 查带有历史成分身份的分钟线：

```sql
SELECT datetime, ticker, close, volume
FROM bars_1m_in_index
WHERE cik = 1326801
  AND datetime >= TIMESTAMP '2022-06-01'
  AND datetime < TIMESTAMP '2022-07-01'
ORDER BY datetime;
```

直接查 Parquet 时使用
`read_parquet('<本次输出的 Parquet 路径>/year=*/month=*/*.parquet', hive_partitioning = true)`，
并按 `year` 和 `month` 筛选需要的分区。可执行 DDL 在
[`src/minutebars/schema.sql`](src/minutebars/schema.sql)，
下载与导出进度表见 [`src/minutebars/live_schema.sql`](src/minutebars/live_schema.sql)。

## 历史名单保存在仓库里

`data/reference/` 下的文件是提交进仓库的（小文件，CSV/JSON）：

- `sp500_historical_components.csv` — fja05680/sp500 时点快照（MIT），
  1996-01-02 至 2026-08-18，2,720 行，快照日期 2026-12-01
- `sp500_historical_components_chinobing.csv` — chinobing 每日快照，
  1996-01-02 至 2026-12-01，3,961 行，补 fja 文件 2026-09 之后的变化
- `sp500_changes_since_1996.csv` — chinobing 加/减变更日志，704 行
- `sp500_constituents_current.csv` — 2026-12-01 当天名单，503 家
- `membership_union.csv` — 由上面快照算出的并集，604 个代码
- `SOURCES.json` — 每个快照的来源 URL、仓库 commit、sha256、日期范围
- `hf_symbols.json` — HF 公开 `/v1/symbols` 列表（2026-11-28 版，1,253 只）

`update-constituents` 每次重拉快照前会先把旧快照存到
`data/reference/archive/`（`.gitignore` 已排除，不进仓库）。

## HF API Key 阻塞现状

首次下载需要 HF API Key。2026-12-01 实测：

- `GET /v1/symbols` 是公开的，不用 Key，能拿到 1,253 只代码的
  `last_modified` / `size_bytes`（已存为 `data/reference/hf_symbols.json`）。
- `GET /v1/bars/AAPL?version=clean` 不带 Key 返回 **HTTP 401**：
  `Authentication required. Provide your API key in the X-API-Key header
  (or log in). Get a key at https://hfdatalibrary.com/pages/account`。
- 没有 Key 时 `minutebars update` 明确报错退出（exit 2），不编造数据，
  `data/summary.csv` 里对应行就是 `blocked_no_api_key`。

解决办法：去 <https://hfdatalibrary.com/pages/account> 免费注册
（姓名、邮箱、密码、机构、国家、角色，不用信用卡），Key 形如 `hfd_...`，
每 30 天过期，到期重新注册/刷新。拿到后 `export HF_API_KEY='hfd_...'` 再跑
`minutebars update`。也可以用 `--api-key` 参数传入。

**打包下载备选（未验证，不可直接用）：** HF 网站 Download 页有 S&P 500 /
行业 Parquet 打包下载按钮，但 2026-12-01 检查页面源码发现，打包流程是向
`/v1/download-token/{ticker}?version=&format=&timeframe=` 请求带签名的下载
链接，需要登录后的 Bearer 会话——同样要账号，没有验证过的免账号打包 URL。
代码里 `download.py:download_bundle()` 明确标了 TODO，调用就报错，不会假装
已验证。如果以后确认了免账号的打包 URL，在那里实现即可。

## 项目结构

```
MinuteBars/
  pyproject.toml          # project.name=minutebars, requires-python>=3.12
  uv.lock                 # uv lock 生成
  .python-version         # 3.12
  README.md
  .gitignore              # data/*.parquet、.venv/、state.json、logs/ 等
  src/minutebars/
    __init__.py  __main__.py   # python -m minutebars 入口
    cli.py         # click CLI: update / update-constituents / validate
    config.py      # 窗口、路径、API 端点、Key 解析（HF_API_KEY / HF_DATA_API_KEY）
    constituents.py # 时点名单 -> 并集、重拉快照、diff
    download.py    # HF API 下载、重试、限速、--bundle TODO
    incremental.py # 时间转换、下载日期下界及旧格式工具
    validate.py    # 本地 Parquet 覆盖校验、重写 data/summary.csv
    live_storage.py # DuckDB 增量写入和按日导出
    storage.py     # 离线全量快照和按月导出
    storage_reference.py # 公司身份与历史成分区间
    schema.sql     # DuckDB DDL
  data/reference/         # 提交进仓库的历史名单快照（见上）
  data/live/              # 增量 DuckDB、每日 Parquet、待入库暂存
  data/storage/           # 独立的离线快照
  tests/                  # 不联网、不依赖 Key
```

## 验证

```bash
uv sync --locked
uv run --locked pytest -q
uv run minutebars update-constituents --dry-run
```

测试使用模拟下载文件，覆盖从空目录回填、版本没变时跳过下载、重叠窗口内修订、
全量补修，以及写库和导出中断后续跑。真实行情接口联调需要 HF API Key。

## 引用

- HF Data Library: Elkassabgi, A. (2026). HF Data Library: Free 1-Minute
  Intraday U.S. Equity Data. Zenodo. https://doi.org/10.5281/zenodo.19501605
- 成分名单：fja05680/sp500 (MIT), chinobing/historical_sp500_constituents
