# `vec-sql` — 向量化列式 SQL 查询引擎（迷你版 DuckDB）

> 从零使用 **Stable Rust (Edition 2024)** 手写的嵌入式列式 OLAP SQL 查询引擎，打通 **SQL Lexer/Pratt Parser → Binder/Catalog → RBO 优化器 → 列式向量化 + AVX2 SIMD + Morsel-Driven 并行执行引擎** 全链路，无 `arrow-rs`、无 `sqlparser-rs`、无 C/C++ 原生构建依赖。

## SQL 优化实验室

双击 [SQL优化实验室.html](./SQL优化实验室.html)，即可离线对照同一条 SQL 的逐行、向量化和并行执行计划。先在「按区域汇总折扣」里切换谓词下推，观察扫描输出从 120,000 行降到 25,000 行，再展开算子查看过滤条件与实际耗时。切换到「结果行」可核对 DuckDB 给出的参考值。

随附快照包含 **3 个样例、44 组真实执行配置**。另有 72 条固定种子 SQL，分别在四种引擎配置下与 DuckDB 和 SQLite 比较，共 576 次对照，未发现差异。页面只切换已有测量值。重跑以下命令可生成新的快照，详细口径和失败复现方法见 [实验室说明](./lab/README.md)。

```powershell
python lab/run.py
python lab/run.py --verify-only --oracle sqlite
```

需要 Python 3.10+ 和已缓存 Cargo 依赖。默认使用 Python 内置的 SQLite，检测到 DuckDB 时一并对照。生成器只写项目内的测量文件和 HTML，不启动服务。

[差分工作流](./.github/workflows/sql-differential.yml) 对涉及代码的推送和 PR 执行 64 次 SQLite 对照，每周一及手动运行时执行 2,048 次 DuckDB 和 SQLite 联合对照。失败时每个 JSON 自带一条 SQL 的完整输入、预期值和实际值。参见[本地验收与重放指南](./lab/持续集成与重放.md)，也可直接运行下列命令。第一条会重现故意注入的计数偏差并退出 1，第二条重新计算参考值后退出 0。

```powershell
python lab/replay.py lab/examples/reference-drift.json
python lab/replay.py lab/examples/reference-drift.json --fresh-oracle
```

![6M-row Benchmark Speedup Chart](./benchmarks/speedup_chart.svg)

---

## 核心性能成绩（6,000,000 行 × 20 列 Snappy Parquet）

在 **TPC-H SF1 量级（6,000,000 行 × 20 列，60 RowGroups，578.44 MB）** 上执行范围过滤 + `Decimal128` 聚合查询（详见 [benchmarks/results.md](./benchmarks/results.md)）：

| 执行配置 | 耗时 (ms) | 相对逐行加速比 |
| :--- | ---: | ---: |
| **Row Volcano (`--no-opt`)** | **3,981.19** | `1.0×` |
| **Vectorized (`--no-opt`, 1T)** | **1,881.56** | **`2.1×`** |
| **SQLite3（内存 500k 实测 19.14ms，线性外推 6M\*）** | **~229.74** | `~17.3×` |
| **Vectorized (+ 全量 RBO + AVX2 SIMD, 1T)** | **37.17** | **`107.1×`** |
| **Vectorized (+ 全量 RBO + AVX2 + Morsel 并行, 24T)** | **12.78** | **`311.5×`** |

> `VectorizedFilter` 在引入 AVX2 SIMD 与无装箱 `SelectionVector` 后，过滤 **300,000 行** 仅耗时 **`0.89ms`**（对比优化前 Phase 3 处理 150,000 行的 `20.52ms`，单算子提速 **`~46×`**）。

---

## 系统架构

```mermaid
flowchart TD
    SQL["SQL 字符串\n(SELECT ... FROM customer, orders, lineitem WHERE ...)"] --> Parser["手写 Lexer + 递归下降 / Pratt Parser"]
    Parser --> Binder["Binder / Catalog\n(Schema 绑定 / 隐式逗号连接 / Decimal128 推导)"]
    Binder --> LPlan["LogicalPlan"]
    LPlan --> Opt["5-Pass RBO 优化器\n1. 常量折叠与布尔化简\n2. 谓词下推（含跨 Projection & CrossJoin 融合）\n3. 列裁剪（Projection Pushdown）\n4. Limit + Sort → TopN 融合\n5. CBO-lite Join BuildSide 重排"]
    Opt --> Exec{"执行器分发"}
    Exec -->|"Parquet 多 RowGroup 聚合"| Par["Morsel-Driven 并行管道\n(AtomicUsize 窃取 + 线程局部聚合)"]
    Exec -->|"通用查询 / 多表 Join"| Pull["Pull-Based 向量化执行器\n(DataChunk=2048 + SelectionVector + AVX2)"]
    Exec -->|"--engine row"| Row["逐行火山基线引擎\n(RowVolcanoExecutor)"]
    Par --> Out["表格 / CSV 输出 & EXPLAIN ANALYZE 剖面树"]
    Pull --> Out
    Row --> Out
```

---

## `EXPLAIN ANALYZE` 实测示例

### 1. 600 万行 × 20 列宽表（Morsel-Driven 并行 + AVX2 SIMD + RowGroup 裁剪 + 列裁剪）

```text
EXPLAIN ANALYZE
GlobalAggregate [MorselParallel, threads=3, group_by=0, aggs=[SUM(...), COUNT(*)]]   in=40556  out=1
└── VectorizedFilter [SIMD=AVX2, shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' AND region = 'ASIA']   in=300000  out=40556
    └── ParquetScan [wide, cols=[shipdate, price, discount, region]]   out=300000  rg=60/57_pruned
Total Execution Time: 11.87ms
```

### 2. 标准 TPC-H Q3（隐式逗号连接自动融合为双 `HashJoin` + `TopN`）

```text
EXPLAIN ANALYZE
TopN [limit=10, keys=2]   time=0.03ms  in=93  out=10
└── VectorizedProject [[l_orderkey, revenue, o_orderdate, o_shippriority]]   time=0.00ms  in=93  out=93
    └── HashAggregate [group_by=3, aggs=[SUM(...)]]   time=0.11ms  in=291  out=93
        └── HashJoin [Inner, equi_keys=1, build=Left]   time=0.54ms  in=3249  out=291
            ├── HashJoin [Inner, equi_keys=1, build=Left]   time=0.07ms  in=504  out=93
            │   ├── VectorizedFilter [c_mktsegment = 'BUILDING']   time=0.06ms  in=200  out=40
            │   │   └── CsvScan [customer, cols=[c_custkey, c_mktsegment], pushdown=[c_mktsegment = BUILDING]]
            │   └── VectorizedFilter [o_orderdate < DATE '1995-03-15']   time=0.03ms  in=1000  out=464
            │       └── CsvScan [orders, cols=[o_orderkey, o_custkey, o_orderdate, o_shippriority], pushdown=[o_orderdate < 1995-03-15]]
            └── VectorizedFilter [l_shipdate > DATE '1995-03-15']   time=0.20ms  in=5000  out=3156
                └── CsvScan [lineitem, cols=[...], pushdown=[l_shipdate > 1995-03-15]]
```

---

## 核心技术亮点

1. **DuckDB 风格列式内存底座（`src/types/`）**：
   - `VECTOR_SIZE = 2048`（单列 8B 定长批 16KB，驻留 L1d Cache）。
   - 三态 `ColumnVector`（`Flat` / `Constant` / `Dictionary`）+ `ValidityMask`（`AllValid` 零分配快路径）+ `SelectionVector`（自动复合展平，零拷贝过滤）。
   - 原生 `Decimal64` / `Decimal128` 防溢出定点数与 Howard Hinnant 纯整数 `Date32` + 日历感知 `Interval`（`1996-02-29 + 1 YEAR = 1997-02-28`）。
2. **低层 Parquet v60 直解与零拷贝 CSV（`src/storage/`）**：
   - `parquet = { version = "60", default-features = false, features = ["snap"] }` 直接通过 `ColumnReader` 解码进自研 `ColumnVector`，支持 RowGroup Min/Max 三态统计裁剪。
   - 4MB 缓冲 CSV Scanner 支持 `\n`/`\r\n` 和 RFC-4180 引号转义。前 1,000 行用于推断列类型。若样本含 Decimal64 列，注册表或直接打开文件时会继续读取余下记录，在执行查询前确定全列的小数位数。无此类列的文件仍只采样。
3. **Stable Rust AVX2 SIMD 运行时分发（`src/execution/simd/`）**：
   - 基于 `std::arch::x86_64` 与 `is_x86_feature_detected!("avx2")` 缓存分发，无须 Nightly `std::simd`。
   - `unsafe` 严格隔离在 `src/execution/simd/` 内，全部配有 `// SAFETY:` 论证及标量等价对拍单测（覆盖 `NaN`、`-0.0`、`MIN/MAX` 与 16 种非对齐长度）。
4. **工程质量底线**：
   - 非测试 `src/` 代码 **`0` 处 `.unwrap()` / `.expect()`**；
   - `RUSTFLAGS='-D warnings'` 零警告通过全部 **50 个 Rust 测试**，涵盖单元测试、TPC-H Q1·Q3·Q6、优化器、多线程一致性、[查询回归](./tests/query_regressions.rs)及[实验室输出](./tests/lab_profile.rs)。实验室另有 6 个 Python 测试。

---

## 快速上手

```powershell
# 运行全部测试
cargo test --offline --all-targets

# 编译 Release 可执行文件
cargo build --offline --release

# 启动交互式 REPL
.\target\release\vec-sql.exe

# 一次性查询本地 Parquet / CSV（支持 --engine row|vectorized、--threads <n>、--no-opt、--format csv|table）
.\target\release\vec-sql.exe --register lineitem=data\lineitem.parquet --timer -c "EXPLAIN ANALYZE SELECT SUM(l_extendedprice * l_discount) FROM lineitem WHERE l_shipdate >= DATE '1994-01-01'"

# 复现 600 万行 × 20 列基准压测并重新生成 SVG 图表
cargo build --offline --release --example bench_wide
python benchmarks\run_benchmarks.py
```

---

## 设计文档与资料

- [修复与建议](./修复与建议.md) 记录 CSV 精度、去重排序、条件表达式与右连接的复现方式及验证结果。
- [01-pre-research.md](./docs/01-pre-research.md)：技术预研报告与架构决策记录（ADR-001 ~ ADR-007）
- [02-specification.md](./docs/02-specification.md)：系统架构、内存布局、SQL 语义与工程规范
- [03-future-roadmap.md](./docs/03-future-roadmap.md)：当前状态客观评估、已知边界与后续开发建议路线图
- [benchmarks/results.md](./benchmarks/results.md)：600 万行基准测试原始数据与 `EXPLAIN ANALYZE` 实测
