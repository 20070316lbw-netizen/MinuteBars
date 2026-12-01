# 成分名单：身份与多段进出设计草案（2026-12-01，未实施）

> 状态：设计讨论稿，不是已实现的代码。全量 HF 下载正在后台跑，本设计不改下载逻辑，只加三张表 + 一个读取过滤函数。
>
> **已定（Ong 2026-12-01）：身份主键用 CIK。** Ong 会在 Parquet 之后用 DuckDB 写 DDL，DuckDB 方案见 `duckdb-schema.sql`。CIK 用 BIGINT（Apple 320193、Meta 1326801），显示时 `lpad(cik::VARCHAR, 10, '0')`。查不到 CIK 的不进 `companies` 表、不造 `cik=0` 的假公司，放 `companies_unmapped`，其他表的 `cik` 留 NULL + `needs_review=true`。
>
> **已定（Ong 2026-12-01）：gap 阈值 30 天。** gap < 30 天合并（公告 vs 生效修正），gap >= 30 天拆成新 spell。
>
> **已定（Ong 2026-12-01）：SEC 官方名单拉回来了，留在仓库。** `data/reference/sec_company_tickers.json`（10,358 条，2026-11-30 版）+ `sec_company_tickers_exchange.json`（同 10,358 条，加 exchange 列），`SOURCES.json` 已记来源和 SHA。注意：SEC 名单是**当前** ticker→CIK，不是历史名单，且 SEC 的 ticker 字段是 EDGAR ticker，不总等于交易所 ticker。
>
> **文件命名（已定方向）：下载时仍用 ticker 命名，CIK 是 DuckDB 里的键，不是文件名。** 下载正在跑（2026-12-01 22:03 已下 198 个文件、1.2 GB），中途改名会打断 `state.json` 和下载子代理。`data/{ticker}.parquet` 不动，入库时用 `ticker_cik_map.csv` join 出 CIK / spell_id。下载跑完后如需 CIK 命名的文件，再用脚本批量重命名 / 建视图，不在下载中途改。

## 1. 问题：ticker 不是身份

ticker 只是一个标签，会变、会重用。公司、ticker、进指这三层要分开：

| 情况 | 例子（实测） | 本质 |
|---|---|---|
| 同一家公司，同一 ticker，进—出—再进 | CE：2004-02-27 出，2018-12-24 再进，间隔 5414 天；FSLR：2017-03-20 出，2022-12-19 再进，间隔 2100 天；EQT：2018-11-13 出，2022-10-03 再进，间隔 1420 天 | 同一 company_id，多段 spell |
| 同一家公司，ticker 改名 | FB→META（2022-06-09）、SQ→XYZ（2025-01-21）、PKI→RVTY、FISV→FI（2023-06-08）→FISV（2025-11-13，间隔 889 天） | 同一 company_id，多 ticker 标签 |
| 不同公司，同一 ticker（重用） | 经典：老通用汽车破产退市，新通用汽车 2010 年 IPO 用回 GM，同名同 ticker，不同 CIK；窗口外案例，需用 CIK 区分 | 不同 company_id，同一 ticker 标签 |
| 不同公司，同一公司名（名字重用） | 破产重组后新公司沿用老名字，如老 GM / 新 GM；名字相同，CIK 不同 | 不同 company_id，同一名字 |

在 2022-03-07 至 2026-11-28 窗口内，8 个“加了两次”的代码经核对都不是真长期重用（COIN 1 天、PANW 17 天、APP/HOOD/EME 15 天，多为公告日 vs 生效日修正；BF-B/BRK-B 是点改横线）。但全历史（1996 起）里间隔 >90 天的再进有 20+ 个，说明这不是 corner case，是必须建模的常规情况。

## 2. 核心原则

- **公司身份用 CIK，不用 ticker，也不用公司名。** CIK 是 SEC EDGAR 的稳定 ID，免费公开（`https://www.sec.gov/files/company_tickers.json`），无 Key。
- **ticker 是标签，有有效期。** 同一 ticker 在不同时间可以指不同公司；同一公司在不同时间可以用不同 ticker。
- **进指是一段 spell，不是“在 / 不在”两个日期。** 一个公司可以有 spell 1、spell 2……
- **价格文件按 ticker 存，身份按 spell 过滤。** HF 的文件本身就是按 ticker 的，如果 ticker 被重用，HF 文件里会把两家公司连在一起，中间有个空档。必须用 spells 表在读取时切开，不能指望文件名区分。

## 3. 拟建的三张表

### 3.1 `data/reference/companies.csv` — 公司身份

```
company_id, cik, legal_name, first_seen, last_seen, source, confidence
C0000320193, 320193, Apple Inc., 2022-03-07, 2026-11-28, sec_edgar, high
C0001467858, 1467858, Meta Platforms Inc., 2022-03-07, 2026-11-28, sec_edgar, high
C0000000000, , <名字未匹配到 CIK>, 2023-06-03, 2026-11-28, wikipedia, low
```

- `company_id` = `C` + 10 位 CIK（补零）；查不到 CIK 时先用 `C0000000000` + 名字 slug 占位，并标 `confidence=low`，进 `needs_review`。
- 公司名来自 Wikipedia *Historical components* 的 Added/Removed 栏 + SEC EDGAR 名称，做交叉核对。

### 3.2 `data/reference/ticker_map.csv` — ticker 标签的有效期

```
ticker, company_id, valid_from, valid_to, event, source
FB, C0001467858, 2022-03-07, 2022-06-08, rename_to_META, fja05680
META, C0001467858, 2022-06-09, 2026-11-28, rename_from_FB, fja05680
FISV, C000..., 2022-03-07, 2023-06-07, rename_to_FI, fja05680
FI, C000..., 2023-06-08, 2025-11-12, rename_from_FISV, fja05680
FISV, C000..., 2025-11-13, 2026-11-28, rename_back_from_FI, fja05680
GM, C000..., 2009-06-01, 2009-06-01, delist_bankruptcy, wikipedia
GM, C000...（新）, 2010-11-18, 2026-11-28, ipo_reuse_ticker, wikipedia
```

- 同一 ticker 出现两次、对应不同 `company_id`，就是重用，自动标 `reuse=true`。
- 同一 `company_id` 出现两个 ticker，就是改名。

### 3.3 `data/reference/membership_spells.csv` — 进指段

```
spell_id, ticker, company_id, spell_no, spell_start, spell_end, gap_days_prev, reason, reuse_suspected, needs_review
COIN-1, COIN, C000..., 1, 2025-05-13, 2025-05-14, , add, false, false
COIN-2, COIN, C000..., 2, 2025-05-17, 2026-11-28, 3, re-add, false, false
CE-1, CE, C000..., 1, 2001-04-02, 2004-02-27, , add, false, false
CE-2, CE, C000..., 2, 2018-12-24, 2026-11-28, 5414, re-add, false, false
GM-1, GM, C000...（老）, 1, ..., 2009-06-01, , add, false, false
GM-2, GM, C000...（新）, 2, 2010-11-18, ..., 532, ipo_reuse, true, true
```

- `spell_id` = `{ticker}-{spell_no}`，在同一 ticker 内自增；跨 ticker 不共享编号。
- `spell_end` 为空表示截至窗口末仍在指（2026-11-28）。
- `membership_union.csv` 保持不变做兼容，只加两列：`spell_count`、`reuse_suspected`。

## 4. 检测规则（草案）

从 `sp500_changes_since_1996.csv` 的 add/remove 事件 + 快照算：

- gap < 30 天：当噪声合并。实测：COIN 1 天、PANW 17 天、APP/HOOD/EME 15 天，都是公告 vs 生效修正，合并后 spell 只有一段。
- gap 30–180 天：拆成两段，但标 `needs_review=true`，要人工看名字/CIK 是否变了。
- gap > 180 天：默认拆成两段。再查 CIK：
  - CIK 相同 → 同一家公司回来，`reuse_suspected=false`，`company_id` 相同。
  - CIK 不同 → 不同公司重用 ticker，`reuse_suspected=true`，`company_id` 不同，`needs_review=true`，读取时必须切开。
  - CIK 查不到 → `reuse_suspected=unknown`，`needs_review=true`，不自动下结论。
- 名字变了但 CIK 相同 → 改名，不是重用。
- 名字相同但 CIK 不同 → 名字重用，是重用（老 GM / 新 GM 就是这种情况）。

## 5. 价格文件怎么处理（草案，待定）

- **方案 A（推荐，先做）：文件不动，读取时过滤。** `data/{ticker}.parquet` 保持现在这样，全量下载不受影响。新增一个读取函数 `load_bars(ticker, start, end, company_id=None)`，内部 join `membership_spells.csv`，只返回该 spell 内的 bar；如果 `reuse_suspected=true` 且没传 `company_id`，直接报错，逼调用方选公司，不许含糊地混用。
- **方案 B（v2 再做）：拆文件。** `data/{ticker}_{spell_no}.parquet` 或 `data/{company_id}.parquet`。干净，但要重切已下载的文件，且 HF 文件名不再一一对应，下载和增量逻辑都要改。现在下载正在跑，不建议这时切。

## 6. 待决定的四个问题

1. **身份主键：** CIK 为主、查不到时用名字占位，还是只用 ticker+date、不建身份表？
2. **gap 阈值：** 30 天合并 / 180 天拆分，这个阈值可以吗，还是改成 7 天 / 90 天？
3. **价格文件：** 方案 A（文件不动 + 读取过滤）还是方案 B（拆文件）？
4. **不确定的重用：** 默认拆分并标 `needs_review`，还是默认合并、等人工确认后再拆？
