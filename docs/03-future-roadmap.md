# 03 - 后续开发建议与演进路线图

> **编制日期**：2026-12-23  
> **基准版本**：Phase 4 + 查询正确性修复 + SQL 优化实验室（`vec-sql v0.1.0`）  
> **编写原则**：基于实测数据与已知局限做客观取舍，不堆砌未验证的概念。

---

## 1. 当前状态客观评估

### 1.1 已验证能力

| 维度 | 当前状态 | 证据 |
| :--- | :--- | :--- |
| **执行引擎** | 自研列式 `DataChunk(2048)` + `SelectionVector` + 三态向量 + `ValidityMask`；附带共享 `LogicalPlan` 的逐行火山基线 | `src/types/`、`src/baseline/` |
| **存储扫描** | 低层 `parquet v60`（纯 Rust `snap`）直解 + RowGroup Min/Max 裁剪；4MB 缓冲 CSV Scanner（RFC-4180 + CRLF + 自动推断） | `src/storage/` |
| **SQL 与优化器** | 手写 Lexer/Pratt Parser + Binder（支持隐式逗号连接、`INNER`/`LEFT`/`RIGHT`/`CROSS JOIN`、子查询、`GROUP BY`/`HAVING`/`DISTINCT`/`ORDER BY`/`CASE`）+ 5 个可独立开关的 RBO Pass | `src/sql/`、`src/planner/optimizer/` |
| **向量化加速** | Stable Rust `std::arch::x86_64` AVX2 运行时分发过滤（`unsafe` 隔离于 `src/execution/simd/`）+ 无装箱 `Decimal64`/`Decimal128` 快路径 + 多 RowGroup Parquet 聚合 Morsel-Driven 并行 | `src/execution/simd/`、`src/execution/pipeline/` |
| **质量与验证** | Rust **59+ 项测试**（含 13 项专项回归、Milestone 5B 语法测试与盲审回归）+ Lab **6 项单测**；随附 **DuckDB 2.0.1 + SQLite 3.50.4 共 576 次自动差分对照**与 44 组展示查询核对通过；非测试 `src/` 含 **0 处 `.unwrap()`/`.expect()`** | `tests/`、`lab/`、[修复与建议.md](../修复与建议.md) |
| **可观测性** | `EXPLAIN LOGICAL/PHYSICAL/ANALYZE`、`--json`、`--profile-json`（并行节点标注 `"timing": "cpu_sum"` / `"wall"`）、离线 [SQL优化实验室.html](../SQL优化实验室.html) 与 GitHub Actions CI 工作流 | `src/profile.rs`、`.github/workflows/sql-differential.yml` |

### 1.2 当前已知边界与工程权衡

1. **CSV 推断的二扫代价与盲区**：前 1,000 行出现 `Decimal64` 列时，为确保定点数标度不受行顺序影响，注册/打开文件会顺着扫描完整文件；对超大带小数 CSV 会产生额外 I/O 与解析开销。另一方面，若前 1,000 行全为整数而第 1,001 行才出现小数，仍按整数读取并报错。
2. **并行覆盖面有限**：当前 Morsel-Driven 并行仅覆盖「`ParquetScan → [Filter] → Aggregate → [Having/Project/Sort/TopN/Limit]`」且活跃 RowGroup ≥ 2 的场景；多表 `HashJoin`、普通宽表扫描与 CSV 扫描仍走单线程执行。
3. **部分热路径仍有装箱开销**：`GlobalAggregate` 与 `Decimal64` 过滤/乘加已完成去装箱，但分组 `VectorizedHashAggregate` 与 `VectorizedHashJoin` 的构建/探测循环仍按行构造 `Vec<ScalarValue>`，在高基数分组与大连接下存在可观的优化空间。
4. **外部基准（已更新）**：已完成与 `DuckDB 2.0.1` 在 6M `lineitem` / 1.5M `orders` / 150k `customer` SF1 Snappy Parquet 上的同场压测与 Peak RSS 对比（详见 [benchmarks/results.md](../benchmarks/results.md) 与根目录 README）。
5. **SQL 语法范围（部分已完成）**：Milestone 5B（`483555c`）已落地 `WITH` CTE、基础窗口函数（`ROW_NUMBER`/`RANK`/`DENSE_RANK`/`SUM`/`COUNT` OVER）、`COUNT(DISTINCT ...)` 与常用标量函数（`COALESCE`/`ROUND`/`SUBSTRING`/`LOWER`/`UPPER`/`EXTRACT`）；相关子查询与更完整的窗口帧语法仍待后续扩展。
6. **Parquet 压缩编解码**：为避免离线环境与无 C/C++ 工具链的编译阻塞，目前仅启用了 `snap` 编解码；外部常见的 Gzip/LZ4/Zstd Parquet 文件尚无法直接读取。

---

## 2. 优先级路线图

### P0 — 正确性、易用性与数据兼容性加固

1. **显式 CSV Schema 注册接口**
   - 在 `CsvTableSource`、CLI `--register` 及 REPL `.register` 上增加可选显式列类型参数（例如 `name:type`）。
   - **收益**：已知表结构时直接跳过采样与全文件小数位复核，根治「前 1,000 行全整数后出现小数」和「每次直读文件路径重复二扫」两个问题。
2. **扩充自动差分覆盖面**
   - 在 [lab/differential.py](../lab/differential.py) 的随机生成器中加入：**多标度 `Decimal` 运算、边界日期（闰年/月末/跨年 `INTERVAL`）、重名列与 `RIGHT JOIN`**。
   - 保持失败用例单文件可重放机制不变。
3. **按需启用纯 Rust Parquet 编解码**
   - 在网络可用时验证并启用 `parquet` 的 `flate2-rust_backend`（Gzip）与 `lz4`（纯 Rust `lz4_flex`），不引入 MSVC/CMake 依赖即可兼容主流开源 Parquet 文件。
4. **区分「推断复核」与「常规基准」**
   - 分别测量正常 CSV、末尾高精度 CSV 和多层 `CASE` 的扫描次数、耗时与峰值 RSS，再决定是否缓存已复核的 CSV 列类型。

### P1 — 执行引擎性能第二曲线

1. **分组 `HashAggregate` 去装箱**
   - 将当前 `Vec<Vec<ScalarValue>>` 键表替换为按列组织的紧凑键存储（至少对单/双列 `Int64`/`Date32`/`Utf8` 常见键走无装箱特化路径），配合批量哈希计算，降低高基数 `GROUP BY` 的堆分配与缓存未命中。
2. **并行化扩展至 `HashJoin` Probe 与 CSV 分片**
   - **`HashJoin`**：Build 阶段完成后将 `JoinHashIndex` 与扁平 Build 列转为只读 `Arc`，多个工作线程并发窃取 Probe 端 Parquet RowGroup 做探测并汇总结果。
   - **CSV**：按换行边界切分 16 MB 字节块（对齐 RFC-4180 引号状态）并发扫描。
3. **16 字节 `GermanString` / `StringView`**
   - 对 `≤ 12 B` 的短字符串（如 TPC-H `'BUILDING'`、`'MAIL'`、`'AIR'`、`'A'`/`'F'`）内联存储，并保留前 4 字节前缀；等值比较、前缀过滤与分组哈希大多数情况下可避免访问数据缓冲。
4. **Profiling 与口径统一**
   - 使用 `samply`（Windows ETW）采样 TPC-H Q1/Q3/Q6 热点并存档火焰图，定量验证去装箱和 `GermanString` 的真实收益；同时在 `EXPLAIN ANALYZE` 文本输出中也显式标注并行算子为 `cpu_sum` 还是 `wall`。

### P2 — SQL 表达力与工业级基准对比

1. **核心 OLAP 语法扩展**
   - `WITH` CTE（含多段复用计划）、`COUNT(DISTINCT expr)`、基础窗口函数（`ROW_NUMBER()`、`RANK()`、`SUM() OVER (PARTITION BY ... ORDER BY ...)`）及常用标量函数（`COALESCE`、`ROUND`、`EXTRACT`、`SUBSTRING`、`LOWER`/`UPPER`）。
2. **TPC-H SF1 同场实测（对齐真实 DuckDB）**
   - 在已安装 `duckdb` 的环境中，用 `CALL dbgen(sf=1)` 生成标准 600 万行 `lineitem` 及配套 `customer`/`orders` Parquet。
   - 对 **Q1、Q3、Q6** 统一测量 P50/P95 耗时离散度、单核 vs 多核扩展曲线（1T/4T/8T/16T/24T）与峰值 RSS 内存，替代当前 `benchmarks/results.md` 中的 SQLite 线性外推列。
3. **工程体验细节**
   - 为 `Cargo.toml` 补齐可选的 `rustfmt` 配置；在后续大重构前保持每轮 Commit 都能通过 `RUSTFLAGS='-D warnings' cargo test --offline --locked --all-targets` 与 `python -B -m unittest discover -s lab -v`。

---

## 3. 建议推进节奏（2~3 周）

| 迭代 | 重点任务 | 状态与结果 |
| :--- | :--- | :--- |
| **Milestone 5A（已完成）** | 16B `GermanString` + 去装箱 `ColumnStore`/`HashAgg`/`HashJoin` + 并行 `HashJoin` Probe + 大 CSV 并行聚合 + 显式 CSV Schema 注册 | ✅ 已提交 `da35abd`（55/55 Rust 测试，6/6 Lab 单测，0 警告） |
| **Milestone 5B（已完成）** | `WITH` CTE + `COALESCE`/`ROUND`/`SUBSTRING`/`LOWER`/`UPPER`/`EXTRACT` + `COUNT(DISTINCT)` + 窗口函数（`ROW_NUMBER`/`RANK`/`DENSE_RANK`/`SUM`/`COUNT` OVER）+ 14 类差分扩展 | ✅ 已提交 `483555c`（59/59 Rust 测试，6/6 Lab 单测，576/576 DuckDB+SQLite 差分零失败） |
| **Milestone 5C（已完成）** | TPC-H SF1 量级（6M `lineitem` / 1.5M `orders` / 150k `customer`）同场对比 DuckDB 2.0.1（P50/P95、1T→24T、Peak RSS、结果校验） | ✅ 已更新 `benchmarks/results.md` 与 `speedup_chart.svg`：Q6 24T **25.87 ms** vs DuckDB **24.27 ms**（RSS 仅 38%），Q1/Q3 分别 `3.67×` / `2.07×`（RSS 38%/48%） |
| **待选外部项** | `samply` Windows ETW 火焰图（本地未安装）；`parquet` `flate2-rust_backend`/`lz4`（需联网拉取 crates.io）；Q1 `Decimal128` 向量化聚合特化与 Q3 Build 端并行化 | ⏸ 待环境支持或下一阶段推进 |
