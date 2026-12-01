# Syncster 备选方案说明（小样本验证，2026-12-01）

> 结论：**可以作为免 Key 备选，先跑通小样本已验证可行，但口径与 HF 不同，不能直接替换。** 首选仍是等 HF API Key；若急用，Syncster 可并行跑一条备选管线，但要单独标注口径、不要与 HF 数据混在同一序列里。

## 1. 验证方法（未登录、未用 token）

- 数据集：`syncster-data/historical-market-data`（Hugging Face，`gated: false`，公开）。
- 方式：直接用 `curl` 访问 `https://huggingface.co/datasets/syncster-data/historical-market-data/resolve/main/data/stocks/1m/<首字母>/<SYMBOL>.parquet`，返回 302 跳到 CDN 公开链接，无需登录、无 401/403。`huggingface_hub` 不需要，项目 `.venv` 里的 pandas/pyarrow 就够。
- 只下载了 3 个单文件做样本（AAPL、AAL、AAP），**未全量下载**。覆盖率用 HF API 的文件清单（tree API，含每个文件大小）精确比对，未下载验证。

## 2. 小样本实测数字

| 代码 | 文件大小 | 总行数 | 起止（UTC） | ≥2022-03-07 的行数 |
|---|---|---|---|---|
| AAPL | 28,788,333 B（27.5 MB） | 2,166,453 | 2016-01-04 → 2026-10-23 | 1,090,628（50.3%） |
| AAL | 16,799,085 B（16.0 MB） | 1,527,091 | 2016-01-04 → 2026-10-23 | 709,669 |
| AAP | 13,990,499 B（13.4 MB） | 1,044,584 | 2016-01-04 → 2026-10-23 | 477,977 |

AAPL 细节（用 `ts` 转美东时间 ET 后统计）：

- 列名只有 7 列：`ts, symbol, open, high, low, close, volume`，**无复权价、无调整因子**。
- `ts` 为 `timestamp[us, tz=UTC]`，README 明确写 "Timestamps (`ts`) are UTC"。
- 常规交易时段（09:30–16:00 ET）每天中位数 **390 根**，p10 也是 390，常规时段完整。
- 但全天中位数 **863 根/天**，覆盖 04:00–20:00 ET 的盘前盘后（最早 03:59、最晚 19:59 ET）。只取常规时段需自行过滤。
- **价格未做拆股复权**：2020-08-28 收盘 501.10，2020-08-31（4:1 拆股后）收盘 129.33；2016-01-04 收盘 105.74 也是拆股前原价。HF 是拆股/分红复权价，两者不可直接拼。
- AAL（2024-09-21 离开指数）、AAP（2023-08-28 离开指数）在 Syncster 里**都有文件且覆盖到 2026-10-23**，即离指后仍有行情，不是按现行名单截断的。

## 3. 对 604 并集的覆盖（精确比对文件清单，非估算）

- 并集 604 个代码；Syncster 的 `sp500` 配置本身只有 502 个（截至 2026-10-25 的**现行名单**），其中 501 个在并集里。
- 但按**全库文件清单**比对（12,049 个股票文件）：**555 个能对上，49 个缺失**。
- 555 个文件的**精确总大小 7.22 GB**（7,221,471,243 B，平均 13.0 MB/个）。这是整文件大小（含 2022-03-07 之前）；只取 2022-03-07 之后约占一半行数，处理后可再压缩，但下载仍需拉 7.22 GB。
- 缺失的 49 个：ABC、ABMD、ANSS、ANTM、ATVI、AVB、BF-B、BK、BLL、BRK-B、CDAY、CERN、CMA、CTLT、CTRA、CTXS、DAY、DFS、DISCA、DISCK、DISH、DRE、EA、EQR、FBHS、FI、FLT、FRC、HES、HOLX、IPG、JNPR、K、MMC、MRO、NLOK、NLSN、PBCT、PEAK、PKI、PXD、RE、SATS、SBNY、SEE、SIVB、TWTR、WBA、WRK。
  - 其中 1 个是纯命名差异：`BRK-B` 在 Syncster 里叫 `BRK.B`（19.36 MB，存在）。
  - 其余多为退市/被收购（ATVI、TWTR、SIVB、FRC、SBNY）或更名（ANTM→ELV、ABC→COR、DISCA/DISCK→WBD，后三个新代码在库里存在，但旧代码无文件，历史不会自动续接）。
  - 其余 54 个并集代码不在 `sp500` 配置里、但在全库其他配置（如 mid_cap）里有文件，即离指成员仍可覆盖。

## 4. 与 HF Data Library 的口径差

| 维度 | HF（原定口径） | Syncster（备选） |
|---|---|---|
| 来源 | IEX HIST（2022-03-07 后），来源明确 | README 未披露上游来源（无 Polygon/Alpaca/Yahoo 等说明） |
| 时区 | ET（HF 文件为美东时间） | UTC，需自行转 ET |
| 时段 | 常规时段 09:30–16:00 | 含盘前盘后 04:00–20:00 ET，需过滤 |
| 复权 | Clean 版拆股/分红复权，9 步清洗 | **未复权**，无清洗说明，"as-is, no guarantee of accuracy or completeness" |
| 成分 | 时点并集 604（我们自建） | `sp500` 配置是现行名单；全库文件可覆盖 555/604 |
| 覆盖截止 | 2026-11-28（窗口终点） | 2026-10-23，**比窗口终点早约 5 周**（数据集 built 2026-10-30） |
| 准入 | 需免费 API Key（现被 401 挡住） | 无需登录、无 Key，直接 HTTPS 下载 |
| 许可 | CC BY 4.0，学术研究 | 未明确许可，仅写研究教育用途、as-is |

另：不要碰 `syncster-data/us-market-1m-data`，那个要先在页面接受条件并登录，不符合免登录备选的要求。

## 5. 建议

1. **首选仍是等 HF Key**：口径（Clean、复权、IEX-only、常规时段）与已定方案一致，`src/minutebars` 的默认 HF 逻辑不用改。
2. **Syncster 可作为备选加进去**，但要作为**独立的第二数据源**实现，接入前必须做：UTC→ET、只取 09:30–16:00、自行处理拆股复权（或明确标注未复权）、ticker 映射表（BRK-B→BRK.B、ANTM→ELV、ABC→COR、DISCA→WBD 等）、49 个缺失代码标注缺失或用其他源补、截止日期只到 2026-10-23 要在文档里写明。
3. 若只做小样本验证或先跑通流程，Syncster 现在就能用；若要出正式研究结果，建议等 HF Key 到手后以 HF 为准，Syncster 仅作交叉核对。
