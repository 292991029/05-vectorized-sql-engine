# Benchmark Results — `vec-sql`

## 1. TPC-H SF1 量级同场对比（`vec-sql` vs `DuckDB 2.0.1`）

- **数据集**：由 DuckDB 2.0.1 SQL 按 TPC-H SF1 精确表基数与列类型生成的 Snappy Parquet（`ROW_GROUP_SIZE=122880`）：
  - `customer.parquet`：150,000 行（1.89 MB，2 RowGroups）
  - `orders.parquet`：1,500,000 行（19.24 MB，13 RowGroups）
  - `lineitem.parquet`：6,000,000 行（82.64 MB，49 RowGroups；日期未排序 → `0` 个 RowGroup 被裁剪，全量扫描测试）
  - > 说明：离线环境中 `target/lab-duckdb` 未预装官方 `tpch` 扩展，因此使用 DuckDB SQL 确定性生成的同基数同类型 Snappy Parquet 文件进行公平同场对比。
- **硬件与构建**：24 逻辑核，AMD64（AVX2 运行时分发），Rust `1.100.1` `--release`，DuckDB `2.0.1`（Python 3.13.8）。
- **测试方法**：1 次预热 + 5 次计时取 **P50 / P95**；`vec-sql` 与 DuckDB 各自独立子进程测量 **Peak RSS**（Windows `GetProcessMemoryInfo`），并对 **Q1 / Q3 / Q6** 全部线程配置做 **`exact / 1e-9` 结果校验（全部通过）**。

![TPC-H SF1 Benchmark vs DuckDB 2.0.1](./speedup_chart.svg)

### 1.1 TPC-H Q6（6M 行范围过滤 + `Decimal` 聚合，`108,747` 行命中）

| 配置 | 内部 P50 (ms) | P95 (ms) | CLI 墙钟 P50 (ms) | Peak RSS (MB) | 相对 DuckDB 同线程 | 结果校验 |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `vec-sql` Row (`--no-opt`) | 1091.33 | 1091.33 | 1105.81 | 12.04 | — | PASS |
| `vec-sql` Vec `1T` | 116.56 | 138.42 | 125.39 | **8.57** | `1.24×` | PASS |
| `vec-sql` Vec `4T` | 45.06 | 45.26 | 54.31 | 16.73 | — | PASS |
| `vec-sql` Vec `8T` | 29.36 | 33.00 | 40.59 | 25.81 | — | PASS |
| **`vec-sql` Vec `24T`** | **25.87** | **27.59** | 39.39 | **56.34** | **`1.07×`（基本持平，RSS 仅 38%）** | PASS |
| `DuckDB 2.0.1` `1T` | 94.14 | 112.14 | — | 57.13 | `1.00×` | 基准 |
| `DuckDB 2.0.1` `24T` | 24.27 | 26.47 | — | 149.04 | `1.00×` | 基准 |

### 1.2 TPC-H Q1（6M 行，`5,788,605` 行通过过滤 → 6 组 `Decimal128` 聚合）

| 配置 | 内部 P50 (ms) | P95 (ms) | CLI 墙钟 P50 (ms) | Peak RSS (MB) | 相对 DuckDB 同线程 | 结果校验 |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `vec-sql` Row (`--no-opt`) | 1468.79 | 1468.79 | 1479.72 | 11.70 | — | PASS |
| `vec-sql` Vec `1T` | 1076.44 | 1095.34 | 1085.18 | **9.28** | `6.16×` | PASS |
| `vec-sql` Vec `4T` | 336.11 | 347.40 | 346.48 | 17.59 | — | PASS |
| `vec-sql` Vec `8T` | 209.63 | 224.41 | 221.56 | 27.54 | — | PASS |
| **`vec-sql` Vec `24T`** | **156.58** | **172.43** | 168.08 | **67.55** | **`3.67×`（RSS 仅 38%）** | PASS |
| `DuckDB 2.0.1` `1T` | 174.82 | 192.52 | — | 60.85 | `1.00×` | 基准 |
| `DuckDB 2.0.1` `24T` | 42.70 | 44.80 | — | 179.44 | `1.00×` | 基准 |

> **Q1 瓶颈客观诊断（来自 `EXPLAIN ANALYZE 1T`）**：`VectorizedFilter` 处理 600 万行仅 **`6.06 ms`**；耗时集中在 **`ParquetScan`（`488.37 ms`，7 列 Snappy 解码）** 和 **`HashAggregate`（`536.11 ms`，5.79M 行做 8 个聚合含 3 层 `Decimal128` 算术与逐行状态更新）**。`1T → 24T` 扩展比为 **`6.87×`**。

### 1.3 TPC-H Q3（三表 Join：150k `customer` × 1.5M `orders` × 6M `lineitem` + Top-10）

| 配置 | 内部 P50 (ms) | P95 (ms) | CLI 墙钟 P50 (ms) | Peak RSS (MB) | 相对 DuckDB 同线程 | 结果校验 |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `vec-sql` Vec `1T` | 431.90 | 470.83 | 444.36 | **37.98** | `2.32×` | PASS |
| `vec-sql` Vec `4T` | 175.14 | 177.40 | 186.87 | 48.82 | — | PASS |
| `vec-sql` Vec `8T` | 150.03 | 154.23 | 161.86 | 60.55 | — | PASS |
| **`vec-sql` Vec `24T`** | **143.56** | **153.42** | 154.81 | **104.59** | **`2.07×`（RSS 仅 48%）** | PASS |
| `DuckDB 2.0.1` `1T` | 185.89 | 212.37 | — | 77.65 | `1.00×` | 基准 |
| `DuckDB 2.0.1` `24T` | 69.21 | 70.74 | — | 216.75 | `1.00×` | 基准 |

> **Q3 扩展性分析**：并行 `HashJoin` Probe 使 `lineitem`（6M 行扫描 + 3.22M 行探测）随线程数显著加速（`1T → 24T` 提速 **`3.0×`**），但当前 Build 端（`customer` 150k + `orders` 1.5M，含 `orders` 扫描 `37.38 ms` + 内层 Join `18.60 ms`）仍为单线程串行执行，导致 `8T` 后趋于平台期（`150.03 ms → 143.56 ms`）。

### 1.4 `EXPLAIN ANALYZE` 实测摘录

```text
-- TPC-H Q6 (24T)
GlobalAggregate [MorselParallel, threads=24, group_by=0, aggs=[SUM(...)]]   in=108747  out=1
└── VectorizedFilter [SIMD=AVX2, l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount >= 0.05 AND l_discount <= 0.07 AND CAST(l_quantity AS DECIMAL(18,2)) < 24.00]   in=6000000  out=108747
    └── ParquetScan [lineitem, cols=[l_quantity, l_extendedprice, l_discount, l_shipdate]]   out=6000000  rg=49/0_pruned
Total Execution Time: 26.39ms

-- TPC-H Q3 (24T)
HashAggregate [MorselParallel, threads=24]   in=312990  out=81600
HashJoin [MorselParallel, threads=24, Inner, on=(o_orderkey = l_orderkey), build=Left]   build_in=145767  probe_in=3220879  out=312990
└── VectorizedFilter [SIMD=AVX2, l_shipdate > DATE '1995-03-15']   in=6000000  out=3220879
    └── ParquetScan [lineitem, cols=[l_orderkey, l_extendedprice, l_discount, l_shipdate]]   out=6000000  rg=49/0_pruned
Total Execution Time: 140.13ms
```

---

## 2. 历史基准：6,000,000 行 × 20 列宽表（RowGroup Min/Max 裁剪验证，Phase 4）

- **数据集**：6,000,000 行 × 20 列 Snappy Parquet（60 RowGroups × 100,000 行，文件大小 **578.44 MB**）
- **测试查询**：
```sql
SELECT SUM(price * (1 - discount)) AS revenue, COUNT(*) AS cnt FROM wide WHERE shipdate >= DATE '1994-01-01' AND shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR AND region = 'ASIA'
```

| 执行配置 | 耗时 (ms) | 相对逐行加速比 |
| :--- | ---: | ---: |
| **Row Volcano (`--no-opt`)** | **3981.19** | `1.0×` |
| **Vectorized (`--no-opt`, 1T)** | **1881.56** | **`2.1×`** |
| **SQLite3（内存 50 万行实测 19.14ms，按线性外推 6M\*）** | **~229.74** | `~17.3×` |
| **Vectorized (+ 全量 RBO + AVX2 SIMD, 1T)** | **37.17** | **`107.1×`** |
| **Vectorized (+ 全量 RBO + AVX2 + Morsel 并行, 24T)** | **12.78** | **`311.5×`** |

> \* Phase 4 历史记录；现已在第 1 节补充与真实 DuckDB 2.0.1 的同场压测数据。
>
> **复现脚本口径说明**：仓库内的 `benchmarks/run_benchmarks.py` 仅复现本节（第 2 节）的 **6M × 20 列宽表 RowGroup 裁剪基准**（依赖 `bench_wide` 示例，与 SQLite 500k 行线性外推对比），且运行后会**覆写** `benchmarks/results.md` 与 `benchmarks/speedup_chart.svg`。第 1 节的 TPC-H SF1（`customer` / `orders` / `lineitem`）vs `DuckDB 2.0.1` 对比表为离线独立基准运行产出，不在 `run_benchmarks.py` 的自动复现范围内。

```text
EXPLAIN ANALYZE (24T, 6M×20 wide table)
GlobalAggregate [MorselParallel, threads=3, group_by=0, aggs=[SUM(...), COUNT(*)]]   in=40556  out=1
└── VectorizedFilter [SIMD=AVX2, shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' AND region = 'ASIA']   in=300000  out=40556
    └── ParquetScan [wide, cols=[shipdate, price, discount, region]]   out=300000  rg=60/57_pruned
Total Execution Time: 11.87ms
```
