# Benchmark Results — `vec-sql` (6,000,000 Rows × 20 Columns)

- **数据集**：6,000,000 行 × 20 列 Snappy Parquet（60 RowGroups × 100,000 行，文件大小 **578.44 MB**）
- **硬件环境**：24 逻辑核，AMD64（AVX2 运行时分发已启用），Rust `1.100.1` `--release`
- **测试查询**：
```sql
SELECT SUM(price * (1 - discount)) AS revenue, COUNT(*) AS cnt FROM wide WHERE shipdate >= DATE '1994-01-01' AND shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR AND region = 'ASIA'
```

## 实测耗时对比（3 次中位数）

| 执行配置 | 耗时 (ms) | 相对逐行加速比 |
| :--- | ---: | ---: |
| **Row Volcano (`--no-opt`)** | **3981.19** | `1.0×` |
| **Vectorized (`--no-opt`, 1T)** | **1881.56** | **`2.1×`** |
| **SQLite3（内存 50 万行实测 19.14ms，按线性外推 6M\*）** | **~229.74** | `~17.3×` |
| **Vectorized (+ 全量 RBO + AVX2 SIMD, 1T)** | **37.17** | **`107.1×`** |
| **Vectorized (+ 全量 RBO + AVX2 + Morsel 并行, 24T)** | **12.78** | **`311.5×`** |

> \* SQLite3 在单机内存建表 500,000 行实测耗时 `19.14ms`（5 列，无 15 列宽表填充开销），按 12× 线性外推至 6,000,000 行作为参考基线。本环境暂未安装 `duckdb`，可后续通过 `pip install duckdb` 补充 DuckDB 实测列。

![Speedup Chart](./speedup_chart.svg)

## `EXPLAIN ANALYZE` 实测（单线程 1T）

```text
EXPLAIN ANALYZE
VectorizedProject [[revenue, cnt]]   time=0.00ms  in=1  out=1
└── GlobalAggregate [group_by=0, aggs=[SUM(...), COUNT(*)]]   time=2.00ms  in=40556  out=1
    └── VectorizedFilter [shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' AND region = 'ASIA']   time=0.89ms  in=300000  out=40556
        └── ParquetScan [wide, cols=[shipdate, price, discount, region], pushdown=[shipdate >= 1994-01-01, shipdate < 1995-01-01, region = ASIA]]   time=30.22ms  in=0  out=300000  rg=60/57_pruned
Total Execution Time: 35.04ms
```

## `EXPLAIN ANALYZE` 实测（Morsel-Driven 并行 24T）

```text
EXPLAIN ANALYZE
GlobalAggregate [MorselParallel, threads=3, group_by=0, aggs=[SUM(...), COUNT(*)]]   in=40556  out=1
└── VectorizedFilter [SIMD=AVX2, shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' AND region = 'ASIA']   in=300000  out=40556
    └── ParquetScan [wide, cols=[shipdate, price, discount, region]]   out=300000  rg=60/57_pruned
Total Execution Time: 11.87ms
```
