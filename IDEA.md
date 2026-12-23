# 05 - 向量化列式 SQL 查询引擎（迷你版 DuckDB）

> **一句话定位**：从零手写一个专攻本地大文件（Parquet / CSV）高速 OLAP 分析的嵌入式 SQL 查询引擎，打通 **SQL Parser → 逻辑计划优化器 → 列式向量化 + SIMD 执行引擎**全链路。

---

## 1. 为什么做这个项目（核心含金量）

这个项目同时覆盖了**编译原理（前端解析 + IR 优化）**、**数据库内核（关系代数 + Join/聚合算法）**和**现代 CPU 体系结构优化（缓存局部性、SIMD、无分支编程）**：
* 传统数据库（如 MySQL）采用行式存储 + 逐行火山模型（Volcano Model），每处理一行都要虚函数调用一次，CPU 指令缓存和分支预测极差。
* 现代分析引擎（DuckDB、ClickHouse、Velox、DataFusion）采用**列式内存布局 + 向量化批处理（每次处理 1024~4096 行）+ SIMD**，能跑出比传统逐行引擎快 10~50 倍的惊人性能。

---

## 2. 系统架构设计

```mermaid
flowchart TD
    SQL["SQL 字符串\n(SELECT k, SUM(v) FROM t WHERE x > 10 GROUP BY k)"] --> Parser["SQL Parser (Tokenizer + Recursive Descent)"]
    Parser --> AST["AST 抽象语法树"]
    AST --> Binder["Binder / Catalog\n(绑定 CSV/Parquet Schema & 类型检查)"]
    Binder --> LPlan["Logical Plan (逻辑查询计划)"]
    LPlan --> Opt["Rule-Based Optimizer (查询优化器)\n• 谓词下推 (Predicate Pushdown)\n• 列裁剪 (Projection Pushdown)\n• 常量折叠 (Constant Folding)"]
    Opt --> PPlan["Physical Plan (物理执行计划)"]
    PPlan --> Exec["Vectorized Execution Engine (向量化执行器)\n• Scan (Parquet/CSV) -> DataChunk (1024行/批)\n• Filter (SIMD Selection Vector)\n• HashJoin / HashAggregate / TopN"]
    Exec --> Out["表格结果 & EXPLAIN ANALYZE 耗时树"]
```

---

## 3. 核心模块与关键技术细节

### 3.1 SQL 前端与绑定器
* **Lexer & Parser**：可以手写递归下降（Recursive Descent + Pratt 表达式解析，最能体现编译功底），也可以先用现成 Parser 快速起步、把核心精力花在优化器与执行引擎上。
* 支持核心 OLAP 语法：`SELECT`, `FROM`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `INNER/LEFT JOIN`, 聚合函数（`COUNT/SUM/AVG/MIN/MAX`）与子查询。

### 3.2 基于规则的查询优化器（RBO）
* **列裁剪（Projection Pushdown）**：一张表有 50 列，SQL 只查了 3 列，从 Scan 算子源头就只读那 3 列，I/O 直接降 90%（配合 Parquet 列存威力巨大）。
* **谓词下推（Predicate Pushdown）**：把 `WHERE` 条件尽量推到 `JOIN` 下方甚至直接推给 Parquet RowGroup 统计信息（Min/Max 裁剪，跳过整个无关数据块）。
* **表达式化简与常量折叠**：例如 `WHERE price > 10 * 5 + 2` 编译期直接算成 `52`。
* **进阶（CBO 雏形）**：基于表行数估计选择更小的表作为 Hash Join 的 Build Side。

### 3.3 列式内存与向量化执行引擎（核心亮点）
* **核心数据抽象 `DataChunk` / `RecordBatch`**：按列存储的定长批次（如 2048 行），支持 Null Bitmap（空值位图）与 **Selection Vector（选择向量）**——做 `WHERE` 过滤时不搬运整行数据，只记录命中行号数组，零拷贝极速过滤！
* **核心物理算子**：
  * `ParquetScan` / `CsvScan`（支持多线程并行扫描分片）
  * `VectorizedFilter`（SIMD 向量化比较，如 `std::simd` 或 AVX2）
  * `VectorizedHashAggregate`（分组哈希表 + 向量化探测与累加）
  * `VectorizedHashJoin`（并行 Build + Probe）
  * `TopN`（有 `ORDER BY ... LIMIT K` 时用堆替代全量排序）
* **`EXPLAIN` & `EXPLAIN ANALYZE`**：可视化打印逻辑计划、优化后物理计划，以及每个算子的实际耗时与输出行数，一眼看清性能瓶颈。

---

## 4. 推荐技术栈与目录规划

* **首选语言**：Rust（生态极好，可直接对接 `arrow` / `parquet` crate，或者纯手写 `DataChunk` 更轻巧）或 C++20。
* **目录结构规划**：
  ```text
  05-vectorized-sql-engine/
  ├── src/
  │   ├── sql/            # Lexer, Parser, AST, Binder
  │   ├── planner/        # LogicalPlan, Optimizer Rules, PhysicalPlanner
  │   ├── storage/        # DataChunk, ColumnVector, CSV/Parquet Reader
  │   ├── execution/      # Filter, Project, HashJoin, HashAgg, Sort/TopN
  │   └── cli/            # 交互式 REPL + 表格渲染 + EXPLAIN ANALYZE
  ├── benchmarks/         # TPC-H 数据生成脚本 + 逐行 vs 向量化对比测试
  └── docs/               # 向量化执行原理与优化笔记
  ```

---

## 5. 分阶段 MVP 路线图（约 6~8 周）

| 阶段 | 时间 | 核心目标 | 验收标准 |
| :--- | :---: | :--- | :--- |
| **Phase 1** | 第 1~2 周 | 定义列式 `DataChunk` + 读 CSV/Parquet + 简单 `SELECT/WHERE/LIMIT` | 能在 REPL 里查本地 100 万行 CSV 并打印美观表格 |
| **Phase 2** | 第 3~4 周 | 实现向量化 `HashAggregate` 与 `HashJoin` + `Sort/TopN` | 跑通 **TPC-H Q1、Q3、Q6** 等经典分析查询，结果与 DuckDB 逐行核对一致 |
| **Phase 3** | 第 5 周 | 查询优化器（列裁剪 + 谓词下推 + Filter-Join 重排）+ `EXPLAIN ANALYZE` | 展示优化前后的计划树与实际扫描行数/耗时巨幅下降 |
| **Phase 4** | 第 6~8 周 | SIMD 过滤加速 + 多线程并行执行（Morsel-Driven Parallelism）+ 压测 | 给出「逐行引擎 vs 向量化 vs 多线程向量化 vs DuckDB/SQLite」对比柱状图 |

---

## 6. 怎么秀肌肉（README 必备交付物）

1. **硬核加速对比图**：在同一份 1,000 万行数据（如 NYC Taxi 或 TPC-H SF1）上，对比：
   * 朴素逐行模式（如 8.5s）
   * 向量化批处理（如 0.9s）
   * 开启列裁剪 + 谓词下推 + 多线程（如 0.15s）
   * 对比 SQLite 与 DuckDB 的实测数据。
2. **`EXPLAIN ANALYZE` 终端截图**：展示优化器如何把一个低效嵌套查询改写成高效流水线，并精确标注每层算子的微秒级耗时。
3. **Flamegraph（CPU 火焰图）**：展示你是如何发现 Hash 冲突或内存拷贝瓶颈并将其消除的。

---

## 7. 参考资料

* **CMU 15-445 / 15-721**：数据库内核与现代分析型数据库经典课程（Andy Pavlo）
* **DuckDB 论文 & 博客**：*DuckDB: an Embeddable Analytical Database*、Morsel-Driven Parallelism 论文
* **RisingLight / Apache DataFusion**：Rust 实现的轻量与工业级 SQL 引擎源码参考
