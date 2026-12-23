# 02 - 向量化列式 SQL 查询引擎架构与工程规范

> **对应预研文档**：[01-pre-research.md](./01-pre-research.md)  
> **技术栈**：Rust Edition 2024 (`rustc 1.100.1`, `x86_64-pc-windows-gnu`) + 自研 DuckDB 风格内核（方案 A）  
> **文档版本**：v1.0（设计冻结基线）  
> **编制日期**：2026-12-23

---

## 1. 范围定义（Goals / Non-Goals / Anti-Goals）

### 1.1 目标（Goals）
1. 从零打通完整 OLAP 查询链路：**SQL Lexer/Parser → Binder/Catalog → LogicalPlan → RBO Optimizer → PhysicalPlan → Vectorized + SIMD Execution Engine → CLI/REPL 表格输出**。
2. 原生支持查询本地 **CSV** 与 **Parquet**（通过 `parquet` v60 低层 `ColumnReader` 直解 + RowGroup Min/Max 统计裁剪）。
3. 正确跑通 **TPC-H Q1、Q3、Q6**（含 `Decimal` 定点数高精度累加、日历感知 `Date32 ± Interval` 与隐式逗号连接），结果与 DuckDB 逐行一致。
4. 内置可公平对照的**逐行火山基线引擎（`baseline::RowVolcanoExecutor`）**与 **`EXPLAIN` / `EXPLAIN ANALYZE`** 微秒级算子剖面树，输出量化性能对比数据与火焰图。
5. Phase 4 落地 **AVX2 SIMD 运行时分发**与 **Push-Based Pipeline + Morsel-Driven 多线程并行执行**。

### 1.2 非目标（Non-Goals）
* 不实现事务（ACID）、WAL 日志、并发写控制或持久化存储引擎；
* 不实现 `INSERT` / `UPDATE` / `DELETE` / `CREATE TABLE` 写入类 DML/DDL（仅只读分析本地文件）；
* 不实现分布式集群、网络 Wire Protocol（PostgreSQL / MySQL 协议）或 JDBC/ODBC 驱动；
* 不引入 LLVM JIT 编译执行；
* 窗口函数（`OVER (...)`）、公用表表达式（`WITH` CTE）与复杂相关子查询暂不列入 v1.0，留作 Phase 5 扩展。

### 1.3 反目标（Anti-Goals）
* **禁止将引擎退化为 `arrow-rs` 或 `datafusion` 的薄壳包装**（不得在核心执行链路上依赖 `RecordBatch` 或 `sqlparser-rs`）；
* **禁止引入需要 MSVC / CMake / clang++ 构建脚本的原生 C++ 依赖**；
* **禁止在未经标量参考与 DuckDB 逐行验证前叠加激进优化或 `unsafe` 代码**；
* **禁止使用 Nightly 特性（如 `#![feature(portable_simd)]`）**。

---

## 2. 代码架构与模块依赖规范

### 2.1 目录结构规范

```text
05-vectorized-sql-engine/
├── Cargo.toml
├── src/
│   ├── lib.rs                  # 库入口与 Engine 对外门面 API
│   ├── main.rs                 # CLI 参数解析与 REPL 启动入口
│   ├── error.rs                # 统一 EngineError 与 Span 行列号报错渲染
│   ├── types/                  # 逻辑类型、标量值、Decimal64、Date32/Interval、DataChunk
│   │   ├── mod.rs
│   │   ├── logical_type.rs     # LogicalType、隐式提升、Decimal 标度推导
│   │   ├── scalar.rs           # ScalarValue（仅用于常量/字面量/基线/输出）
│   │   ├── temporal.rs         # Date32 公历算法 + 日历感知 Interval 加减
│   │   ├── validity.rs         # ValidityMask（all_valid 快路径 + [u64; 32] 位图）
│   │   ├── selection.rs        # SelectionVector（递增 u32 索引数组）
│   │   ├── vector.rs           # ColumnVector (Flat / Constant / Dictionary) & StringBuffer
│   │   └── chunk.rs            # DataChunk 与不变量校验
│   ├── storage/                # 数据源扫描与统计裁剪
│   │   ├── mod.rs
│   │   ├── schema.rs           # ColumnDef / Schema
│   │   ├── stats.rs            # TableFilter & RowGroup Min/Max 三态裁剪判定
│   │   ├── csv_reader.rs       # 零拷贝分块 CSV Scanner + Schema 推断
│   │   └── parquet_reader.rs   # parquet v60 低层 ColumnReader 直解 + 裁剪
│   ├── sql/                    # SQL 前端
│   │   ├── mod.rs
│   │   ├── token.rs            # Token / Keyword / Span
│   │   ├── lexer.rs            # 词法分析器
│   │   ├── ast.rs              # AST 节点定义
│   │   ├── parser.rs           # 递归下降 + Pratt 表达式解析器
│   │   ├── catalog.rs          # 内存 Catalog（注册本地 CSV/Parquet 表）
│   │   └── binder.rs           # 名称解析、隐式连接转换、类型检查、BoundExpr
│   ├── planner/                # 逻辑计划、优化器与物理计划生成
│   │   ├── mod.rs
│   │   ├── logical_plan.rs     # LogicalPlan 节点定义与 Schema 推导
│   │   ├── explain.rs          # 计划树与 EXPLAIN ANALYZE 渲染
│   │   ├── optimizer/          # 有序 RBO Pass 集
│   │   │   ├── mod.rs
│   │   │   ├── const_fold.rs   # 常量折叠与表达式化简
│   │   │   ├── predicate_push.rs # 谓词下推、CrossJoin 融合与 TableFilter 提取
│   │   │   ├── projection_push.rs # 列裁剪
│   │   │   ├── topn_fusion.rs  # Limit + Sort -> TopN 融合
│   │   │   └── join_reorder.rs # 基于行数估算的 Build/Probe 重排
│   │   └── physical_planner.rs # LogicalPlan -> PhysicalPlan 编译
│   ├── execution/              # 向量化执行引擎
│   │   ├── mod.rs
│   │   ├── metrics.rs          # OperatorMetrics 耗时与行数采样
│   │   ├── expr_eval.rs        # 向量化表达式求值（支持 SelectionVector 穿透）
│   │   ├── simd/               # AVX2 Intrinsics 运行时分发与标量回退
│   │   │   ├── mod.rs
│   │   │   ├── filter_avx2.rs
│   │   │   └── filter_scalar.rs
│   │   ├── hash/               # 开放定址线性探测 + 16-bit Hash Salt
│   │   │   ├── mod.rs
│   │   │   ├── hasher.rs
│   │   │   └── agg_table.rs
│   │   ├── operators/          # 物理算子
│   │   │   ├── mod.rs
│   │   │   ├── scan.rs         # CsvScan / ParquetScan
│   │   │   ├── filter.rs       # VectorizedFilter
│   │   │   ├── project.rs      # VectorizedProject
│   │   │   ├── hash_agg.rs     # VectorizedHashAggregate / GlobalAggregate
│   │   │   ├── hash_join.rs    # VectorizedHashJoin (Inner / Left)
│   │   │   ├── sort.rs         # Sort
│   │   │   ├── topn.rs         # TopN (二叉堆)
│   │   │   └── limit.rs        # Limit / Offset
│   │   └── pipeline/           # Phase 4 Push-Based + Morsel-Driven 调度器
│   │       ├── mod.rs
│   │       ├── pipeline.rs     # PipelineSource / PipelineOperator / PipelineSink
│   │       └── scheduler.rs    # 工作窃取线程池与 Morsel 分发
│   ├── baseline/               # 公平对照用的逐行火山引擎
│   │   ├── mod.rs
│   │   └── row_executor.rs
│   └── cli/                    # REPL、元命令与表格输出
│       ├── mod.rs
│       ├── repl.rs
│       └── formatter.rs
├── tests/                      # 集成测试、端到端 SQL 与 TPC-H 对拍测试
├── benchmarks/                 # TPC-H 生成脚本、基准对照脚本与结果图表
└── docs/                       # 预研报告、工程规范与优化笔记
```

### 2.2 模块单向依赖规则

严禁出现循环依赖。所有模块必须遵守以下分层单向依赖：

```mermaid
flowchart TD
    CLI["cli / main.rs"] --> LIB["lib.rs (Engine Facade)"]
    LIB --> SQL["sql (Lexer/Parser/Binder/Catalog)"]
    LIB --> PLAN["planner (LogicalPlan/RBO/PhysicalPlanner)"]
    LIB --> EXEC["execution (Operators/SIMD/Hash/Pipeline)"]
    LIB --> BASE["baseline (RowVolcanoExecutor)"]
    EXEC --> PLAN
    EXEC --> STOR["storage (CSV/Parquet/TableFilter)"]
    BASE --> PLAN
    BASE --> STOR
    PLAN --> SQL
    PLAN --> STOR
    SQL --> STOR
    STOR --> TYPES["types (DataChunk/ColumnVector/Temporal)"]
    SQL --> TYPES
    PLAN --> TYPES
    EXEC --> TYPES
    BASE --> TYPES
    TYPES --> ERR["error.rs"]
```

---

## 3. 核心内存数据模型规范

### 3.1 批次大小常量与逻辑类型

```rust
/// 向量化执行单批最大行数（2048 * 8B = 16KB，可完整驻留单核 L1d Cache）
pub const VECTOR_SIZE: usize = 2048;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LogicalType {
    Boolean,
    Int32,
    Int64,
    Float64,
    /// 定点数：底层存储为 i64，支持 precision <= 18，scale <= precision
    Decimal64 { precision: u8, scale: u8 },
    /// 自 1970-01-01 起的带符号天数 (i32)
    Date32,
    /// 日历感知时间间隔（months: 年*12+月, days: 天）
    Interval,
    /// UTF-8 变长字符串
    Utf8,
    /// 未定型字面量 NULL，在 Binder 阶段参与类型推导
    Null,
}
```

### 3.2 `ValidityMask`（空值位图）

```rust
/// 1 = VALID（非空），0 = NULL（为空）
/// Fast path: all_valid 为 true 时不分配、不扫描位图
#[derive(Debug, Clone)]
pub enum ValidityMask {
    AllValid,
    /// 32 * 64 = 2048 bit，恰好 256 字节（4 个 Cache Line）
    Bitmap(Box<[u64; 32]>),
}
```

* **不变量**：
  * 当 `is_valid(row_idx)` 返回 `true` 时对应位为 `1`，为 `false` 时代表 SQL `NULL`；
  * `all_valid()` 为 O(1) 判定，所有全非空批（TPC-H 绝大部分列）走无分支快速路径；
  * 任何超出逻辑长度 `len` 的尾位在比较或拷贝前不参与业务语义。

### 3.3 `SelectionVector`（选择向量）

```rust
/// 零拷贝过滤索引数组，使用 Arc 便于投影/多列共享同一视图
#[derive(Debug, Clone)]
pub struct SelectionVector {
    indices: Arc<Vec<u32>>,
}
```

* **核心不变量**：
  1. `indices.len() <= VECTOR_SIZE`；
  2. 对所有 `0 <= i < indices.len()`，`indices[i] < underlying_capacity`；
  3. 经过 Filter 算子生成的 `SelectionVector` **元素严格递增**（利于硬件顺序预取与原地交集改写）；
  4. 经过 HashJoin / Sort 重排生成的索引映射允许非单调，必须使用 `Dictionary` 显式表达。

### 3.4 `StringBuffer`（连续字符串缓冲区）

```rust
/// Phase 1-2 标准变长字符串列存储
/// 若有 N 个逻辑元素，offsets 长度必须为 N + 1，且 offsets[0] == 0，单调不减
#[derive(Debug, Clone)]
pub struct StringBuffer {
    pub data: Vec<u8>,
    pub offsets: Vec<u32>,
}
```

* Phase 4 性能演进时可引入 `GermanString`（`#[repr(C)]` 16 字节：`len: u32`, `prefix: [u8; 4]`, `inline_or_ptr: [u8; 8]`）作为可选加速存储，要求与 `StringBuffer` 行为 100% 等价。

### 3.5 `ColumnVector`（三态向量）与 `DataChunk`

```rust
#[derive(Debug, Clone)]
pub enum FlatData {
    Bool(Vec<u8>),        // 0/1 字节数组（便于 SIMD 直接比较与掩码转换）
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Decimal64(Vec<i64>),  // scale 信息保存在 ColumnVector.logical_type
    Date32(Vec<i32>),
    Interval(Vec<IntervalValue>), // { months: i32, days: i32 }
    Utf8(StringBuffer),
    Null,
}

#[derive(Debug, Clone)]
pub enum ColumnVector {
    /// 连续定长/变长物理存储，长度为 raw_len
    Flat {
        logical_type: LogicalType,
        data: FlatData,
        validity: ValidityMask,
    },
    /// 标量广播向量（常量列零内存膨胀，如 `WHERE x > 52` 中的 52）
    Constant {
        logical_type: LogicalType,
        value: ScalarValue,
    },
    /// 字典/选择视图向量（零拷贝表达 Filter 结果或 Join 重排映射）
    Dictionary {
        logical_type: LogicalType,
        child: Arc<ColumnVector>,
        selection: SelectionVector,
    },
}

#[derive(Debug, Clone)]
pub struct DataChunk {
    pub columns: Vec<ColumnVector>,
    /// 逻辑行数，0 <= len <= VECTOR_SIZE
    len: usize,
    /// 可选批级选择向量；Some(sel) 时表明所有列共同按 sel 切片呈现（len == sel.len()）
    selection: Option<SelectionVector>,
}
```

* **`DataChunk` 全局不变量**（通过 `debug_assert_invariants()` 校验）：
  1. `len <= VECTOR_SIZE`；
  2. 若 `selection` 为 `Some(sel)`，则 `sel.len() == self.len`，且所有 `Flat` 列物理长度必须 `> sel.max_index()`；
  3. 若 `selection` 为 `None`，则所有 `Flat` 列物理长度 `>= self.len`（`Dictionary` 列 `selection.len() >= self.len`）；
  4. 所有列的类型顺序与所在算子的输出 `Schema` 严格一致；
  5. **禁止多层嵌套 `Dictionary`**：连续过滤必须重写单层 `SelectionVector`（`new_sel[i] = old_sel[hit]`）。

---

## 4. SQL 语法、类型系统与语义规范

### 4.1 支持的 SQL 语句集

| 语句类别 | 语法范围 | 备注 |
| :--- | :--- | :--- |
| **查询语句** | `SELECT [DISTINCT] <expr_list>` | 支持 `*`、`t.*`、`AS` 列别名（可省略 `AS`） |
| **`FROM` 子句** | 表名、文件路径字面量（如 `'lineitem.parquet'`）、子查询 `(SELECT ...) AS s`、隐式逗号连接 `a, b, c` | 隐式连接由 Binder 转为左深 `CrossJoin` |
| **`JOIN` 子句** | `[INNER] JOIN ... ON`、`LEFT [OUTER] JOIN ... ON`、`RIGHT [OUTER] JOIN ... ON`、`CROSS JOIN` | `RIGHT JOIN` 可在 Planner 阶段规范化翻转（`b LEFT JOIN a`） |
| **过滤与分组** | `WHERE <expr>`、`GROUP BY <expr_list>`、`HAVING <expr>` | `GROUP BY` 支持列名、表达式或位置序号（如 `GROUP BY 1, 2`） |
| **排序与分页** | `ORDER BY <expr> [ASC|DESC] [NULLS FIRST|LAST], ...`、`LIMIT <n> [OFFSET <m>]` | 默认 `ASC NULLS LAST` / `DESC NULLS FIRST`（或显式统一为 `NULLS LAST` 并与测试对拍一致） |
| **聚合函数** | `COUNT(*)`、`COUNT(expr)`、`SUM(expr)`、`AVG(expr)`、`MIN(expr)`、`MAX(expr)` | 预留扩展 `COUNT(DISTINCT expr)` |
| **诊断命令** | `EXPLAIN [LOGICAL \| PHYSICAL] <select>`、`EXPLAIN ANALYZE <select>` | 输出缩进树形计划及算子耗时/行数统计 |
| **表达式字面量** | 整数、小数（默认优先解析为 `Decimal64`）、字符串、布尔、NULL、`DATE 'YYYY-MM-DD'`、`INTERVAL '<n>' DAY\|MONTH\|YEAR` | 支撑 TPC-H 全部日期区间语法 |

### 4.2 Pratt 表达式解析优先级表（由低到高）

| 优先级 | 运算符 / 构造 | 结合性 |
| :---: | :--- | :---: |
| 1 | `OR` | 左结合 |
| 2 | `AND` | 左结合 |
| 3 | `NOT`（前缀） | 右结合 |
| 4 | `=`、`!=` / `<>`、`<`、`<=`、`>`、`>=`、`IS [NOT] NULL`、`[NOT] BETWEEN ... AND ...`、`[NOT] IN (...)`、`[NOT] LIKE` | 非/左结合 |
| 5 | `+`、`-` | 左结合 |
| 6 | `*`、`/`、`%` | 左结合 |
| 7 | 一元 `+`、`-` | 右结合 |
| 8 | 括号 `(...)`、`CAST(expr AS type)`、`CASE WHEN ... THEN ... ELSE ... END`、函数调用 `f(...)`、限定列名 `t.col` | 原子/后缀 |

> **关键语法规则**：`BETWEEN low AND high` 内部必须禁用优先级为 2 的 `AND` 吞并上界，在 Binder/RBO 阶段统一脱糖为 `x >= low AND x <= high`。

### 4.3 三值逻辑（3VL）与 NULL 语义

* **逻辑运算真值表**：
  * `NULL AND FALSE` → `FALSE`；`NULL AND TRUE` → `NULL`；`NULL AND NULL` → `NULL`
  * `NULL OR TRUE` → `TRUE`；`NULL OR FALSE` → `NULL`；`NULL OR NULL` → `NULL`
  * `NOT NULL` → `NULL`
* **各算子对 NULL 的处理规定**：
  * `WHERE` / `HAVING` / `JOIN ON`：仅 `TRUE` 视为命中，`FALSE` 与 `NULL` 均视为不命中。
  * `JOIN` 等值匹配：`NULL = NULL` 为不相等（无法匹配；`LEFT JOIN` 保留左行且右列补 `NULL`）。
  * `GROUP BY` / `DISTINCT`：所有 `NULL` 归入**同一个分组**。
  * `AGG`：`COUNT(*)` 统计所有行（含 NULL）；`COUNT(col)` / `SUM` / `AVG` / `MIN` / `MAX` 忽略 NULL；空组时 `COUNT` 返回 `0`，其余聚合返回 `NULL`。
  * `ORDER BY`：默认将 `NULL` 排在最后（`NULLS LAST`），并支持显式 `NULLS FIRST` / `NULLS LAST`。

### 4.4 类型提升与 `Decimal64` 标度推导规范

| 运算 | 规则 | 示例 |
| :--- | :--- | :--- |
| 数值比较 / 算术隐式提升 | `Int32 → Int64 → Decimal64 → Float64`；`Null` 随对端类型确定 | `Int32 + Int64 → Int64`；`Decimal64(15,2) + Int32 → Decimal64(15,2)` |
| `Decimal64(p1, s1) ± Decimal64(p2, s2)` | 对齐到 `s = max(s1, s2)`，缩放因子 `10^(s - s_i)`，内部 `i128` 检查溢出 | `Decimal(15,2) - Decimal(15,2) → Decimal(15,2)` |
| `Decimal64(p1, s1) * Decimal64(p2, s2)` | 结果标度 `s = s1 + s2`（内部用 `i128` 累加中间态，最终结果若 `s > 18` 报溢出或按规范定标） | `Decimal(15,2) * Decimal(15,2) → Decimal(15,4)` |
| `SUM(Decimal64(p, s))` | 累加器内部存储 **`i128`**，输出标度保持 `s`（高精度格式化，杜绝 `f64` 累计误差） | TPC-H Q1/Q6 `SUM(l_extendedprice * (1 - l_discount))` |
| `AVG(Decimal64(p, s))` | 内部累加 `(sum: i128, count: u64)`，Finalize 转为 `Float64` 或高精度 `Decimal`（与 DuckDB 对齐误差容限 `1e-6`） | TPC-H Q1 `avg_price` |
| `Date32 ± Interval` | 按日历年/月先调整 `(year, month)` 并夹紧月末日（如闰年 `2-29` → 非闰年 `2-28`），再加 `days` | `DATE '1994-01-01' + INTERVAL '1' YEAR → 1995-01-01` |

---

## 5. 逻辑计划与 RBO 优化器规范

### 5.1 `LogicalPlan` 节点清单

| 节点 | 字段要素 | Schema 输出规则 |
| :--- | :--- | :--- |
| `Scan` | `table_name`, `source (Csv/Parquet)`, `full_schema`, `projection: Option<Vec<usize>>`, `filters: Vec<TableFilter>` | `projection` 指定的列子集（默认全列） |
| `Filter` | `predicate: BoundExpr`, `input` | 同 `input.schema()` |
| `Projection` | `exprs: Vec<(String, BoundExpr)>`, `input` | `exprs` 的列名与输出类型 |
| `Aggregate` | `group_by: Vec<BoundExpr>`, `agg_exprs: Vec<AggCall>`, `input` | `group_by` 列 + `agg_exprs` 列 |
| `Join` | `join_type (Inner/Left/Cross)`, `on: Vec<(BoundExpr, BoundExpr)>`, `residual: Option<BoundExpr>`, `left`, `right` | `left.schema() ++ right.schema()` |
| `Sort` | `order_by: Vec<SortKey>`, `input` | 同 `input.schema()` |
| `Limit` | `limit: Option<usize>`, `offset: usize`, `input` | 同 `input.schema()` |
| `TopN` | `order_by: Vec<SortKey>`, `limit: usize`, `offset: usize`, `input` | 同 `input.schema()`（优化融合产物） |

### 5.2 有序 RBO 优化 Pass 规格

优化器按以下固定顺序执行，每轮均保证计划语义等价：

1. **Pass 1：常量折叠与表达式化简（`const_fold`）**
   * 前置条件：无。
   * 规则：
     * 折叠纯常量算术/比较/布尔表达式：`price > 10 * 5 + 2` → `price > 52`；
     * 折叠日期区间常量：`DATE '1994-01-01' + INTERVAL '1' YEAR` → `DATE '1995-01-01'`；
     * 布尔短路化简：`x AND TRUE` → `x`、`x AND FALSE` → `FALSE`；
     * 展开 `BETWEEN low AND high` → `x >= low AND x <= high`（为 RowGroup 裁剪暴露单列区间条件）。
2. **Pass 2：谓词下推与隐式 Join 融合（`predicate_push`）**
   * 规则：
     * 按 `AND` 将 `Filter` 谓词拆分为合取范式（CNF）谓词列表；
     * 穿透 `Projection`（做列引用替换）；
     * 面对 `Join`：
       * 仅引用左表列的谓词：可下推至 `InnerJoin` / `LeftJoin` 左输入；
       * 仅引用右表列的谓词：可下推至 `InnerJoin` 右输入（**严禁下推至 `LeftJoin` 右输入**，否则改变未匹配左行的 NULL 语义）；
       * 形如 `left_expr = right_expr` 的等值连接条件：从 `Filter` 提升进 `Join.on`，**并将 `CrossJoin` 自动融合为 `InnerJoin`**；
     * 到达 `Scan` 节点：提取单列常量比较（`<`, `<=`, `=`, `>=`, `>`）作为 `TableFilter` 附着到 `Scan.filters`，供 Parquet RowGroup Min/Max 裁剪使用（同时保留原 `Filter` 或在批内二次精筛，确保 Partial RowGroup 语义精确）。
3. **Pass 3：列裁剪（`projection_push`）**
   * 规则：自顶向下收集所有被 `Projection`、`Filter`、`Aggregate`、`Join.on`、`Sort` 实际引用的列索引集合，穿透所有算子重写 `Scan.projection` 并重映射列下标。
   * 验收效应：50 列表仅查 3 列时，`ParquetScan` 仅解码 3 个 ColumnChunk。
4. **Pass 4：`Limit + Sort` → `TopN` 融合（`topn_fusion`）**
   * 规则：当 `Limit(limit=Some(k), offset=off)` 的直接子算子为 `Sort(order_by)` 且 `k + off <= 10_000` 时，融合为单算子 `TopN(order_by, k, off)`，空间与时间复杂度由 $O(N \log N)$ 降至 $O(N \log (k + off))$。
5. **Pass 5：基于行数估计的 Join Build/Probe 重排（`join_reorder`）**
   * 规则：读取 `Scan` 暴露的行数估计（Parquet 从元数据 `num_rows` 零开销获得；CSV 按文件大小与样本行均值估算），在 `InnerJoin` 中将**估计行数更小的一侧作为 Build Side（建哈希表）**、更大的一侧作为 Probe Side（流式探测）。
   * 约束：`LeftJoin` 不盲目翻转，以免破坏左表 NULL 填充语义（若需翻转须同时将算子标记为 `RightJoin` 实现）。

---

## 6. 物理执行引擎与核心算子规范

### 6.1 执行接口演进规范

* **Phase 1–3：Pull-Based 向量化接口**
  ```rust
  pub trait PhysicalOperator: Send {
      fn schema(&self) -> &Schema;
      fn open(&mut self) -> Result<()>;
      fn next_chunk(&mut self) -> Result<Option<DataChunk>>;
      fn metrics(&self) -> OperatorMetrics;
      fn children(&self) -> Vec<&dyn PhysicalOperator>;
  }
  ```
* **Phase 4：Push-Based Pipeline + Morsel-Driven 接口**
  ```rust
  pub enum OperatorStatus {
      NeedMoreInput,
      HaveMoreOutput,
      Finished,
  }

  pub trait PipelineSource: Send {
      fn next_morsel_chunk(&self, worker_id: usize, out: &mut DataChunk) -> Result<bool>;
  }

  pub trait PipelineOperator: Send + Sync {
      fn execute(&self, input: &DataChunk, output: &mut DataChunk) -> Result<OperatorStatus>;
  }

  pub trait PipelineSink: Send + Sync {
      type LocalState: Send;
      fn new_local_state(&self) -> Self::LocalState;
      fn consume(&self, local: &mut Self::LocalState, input: &DataChunk) -> Result<()>;
      fn combine(&self, local: Self::LocalState) -> Result<()>;
      fn finalize(&mut self) -> Result<()>;
  }
  ```

### 6.2 核心物理算子算法规范

| 算子 | 关键算法与工程要点 |
| :--- | :--- |
| **`ParquetScan`** | 基于 `parquet` v60 `SerializedFileReader` + `RowGroupMetaData`；打开每个 RowGroup 前评估 `TableFilter`（Min/Max/NullCount）记录 `row_groups_total` 与 `row_groups_pruned`；仅对 `projection` 列创建 `ColumnReader`，按 `VECTOR_SIZE = 2048` 批量解码进 `ColumnVector`。 |
| **`CsvScan`** | 4 MB 读缓冲 + 字节级字段切片；支持引号转义 `""`、空字段转 `NULL`、`\n` 与 `\r\n` 换行；Phase 4 按换行边界切分为 64K-row / 16MB Morsel 并发扫描。 |
| **`VectorizedFilter`** | 向量化计算布尔谓词；若输出可走 AVX2 比较核（如 `i32`/`i64`/`f64`/`Date32`/`Decimal64` 与常量比较），则用 `_mm256_cmp*` + `_mm256_movemask_*` + `trailing_zeros` 提取命中行号；直接原地生成/交集重写 `SelectionVector`，**绝不搬运非谓词列数据**；0 命中批立即跳过。 |
| **`VectorizedProject`** | 对输入 `DataChunk` 零拷贝透传直接列引用（仅复制 `Arc` 或视图），仅对计算表达式（如 `l_extendedprice * (1 - l_discount)`）分配新 `Flat` 目标列并按批计算。 |
| **`VectorizedHashAggregate`** | 若 `group_by` 为空，特化为 **`GlobalAggregate`** 无锁寄存器累加路径；有分组键时，采用开放定址 Linear Probing 哈希表（负载因子 ≤ 50%，16-bit Hash Salt 过滤）；Phase 4 采用**两阶段聚合**：各线程在 `LocalState` 独立聚合，收尾期按分区 Merge。 |
| **`VectorizedHashJoin`** | 支持 `Inner` 与 `Left` Join。Build 阶段物化 Build Side 列并构建紧凑开放定址表（重复键使用 `next: Vec<u32>` 链表，避免 `Vec<Vec<_>>`）；Probe 阶段批量计算哈希 + 探测匹配索引对，利用 `Dictionary` 视图或批量 Gather 输出 `DataChunk`。 |
| **`TopN`** | 维护大小为 `limit + offset` 的固定容量二叉堆（`BinaryHeap`），仅保留前 `limit + offset` 条最优记录，输出时跳过前 `offset` 条。 |
| **`Sort`** | 多键排序（支持 `ASC/DESC` + `NULLS FIRST/LAST`），在 `DataChunk` 合并物化后对行索引切片执行 `sort_unstable_by`（仅排索引再统一 Gather 输出，降低宽行交换成本）。 |

### 6.3 逐行基线引擎（`baseline::RowVolcanoExecutor`）规范
* 与向量化引擎共享完全相同的 SQL Parser、Binder 与 `LogicalPlan`；
* **禁用** RBO 高级优化（可选开关对照：关闭列裁剪/谓词下推）与批量 `SelectionVector` / SIMD，采用经典逐行 `next_row() -> Result<Option<Vec<ScalarValue>>>` 虚函数拉取模型；
* 作为 `benchmarks/` 性能柱状图与正确性交叉校验的基线参照。

### 6.4 `EXPLAIN ANALYZE` 指标结构与输出示例

```rust
#[derive(Debug, Default, Clone)]
pub struct OperatorMetrics {
    pub elapsed_ns: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub batches_out: u64,
    pub row_groups_total: u64,
    pub row_groups_pruned: u64,
}
```

终端输出示例：

```text
EXPLAIN ANALYZE
TopN [limit=10, order_by=[revenue DESC, o_orderdate ASC]]   time=0.41ms  in=11,620  out=10
└── HashAggregate [group_by=[l_orderkey, o_orderdate, o_shippriority], sum(revenue)]   time=18.23ms  in=30,519  out=11,620
    └── HashJoin [INNER, on=(o_orderkey = l_orderkey), build=left]   time=34.80ms  l_in=147,126  r_in=3,245,910  out=30,519
        ├── HashJoin [INNER, on=(c_custkey = o_custkey), build=left]   time=9.15ms  l_in=30,142  r_in=727,158  out=147,126
        │   ├── Filter [c_mktsegment = 'BUILDING']   time=1.82ms  in=150,000  out=30,142
        │   │   └── ParquetScan [customer.parquet, cols=[c_custkey, c_mktsegment]]   time=2.10ms  out=150,000  rg=1/1
        │   └── Filter [o_orderdate < DATE '1995-03-15']   time=2.95ms  in=1,500,000  out=727,158
        │       └── ParquetScan [orders.parquet, cols=[o_orderkey, o_custkey, o_orderdate, o_shippriority]]   time=8.44ms  out=1,500,000  rg=15/15
        └── Filter [l_shipdate > DATE '1995-03-15']   time=6.12ms  in=3,245,910  out=3,245,910
            └── ParquetScan [lineitem.parquet, cols=[l_orderkey, l_extendedprice, l_discount, l_shipdate], pushdown=[l_shipdate > 1995-03-15]]   time=21.30ms  out=3,245,910  rg=60/28_pruned
Total Execution Time: 105.32ms
```

---

## 7. CLI / REPL 与输出规范

### 7.1 命令行调用模式
* 交互式 REPL 模式：`cargo run --release`
* 非交互批处理模式（便于测试脚本与压测自动化）：
  * `vec-sql -c "SELECT ..." --register lineitem=data/lineitem.parquet --format csv|table|json`
  * `--engine vectorized|row`（默认 `vectorized`）
  * `--threads <n>`（默认逻辑核数，`1` 为单线程）
  * `--no-opt`（禁用 RBO 用于优化前后对比实验）

### 7.2 REPL 内置元命令

| 命令 | 功能 |
| :--- | :--- |
| `.register <name> <path>` | 注册本地 `.csv` 或 `.parquet` 文件为只读表 |
| `.open <dir>` | 自动扫描目录下所有 `.parquet` / `.csv` 并以文件名注册 |
| `.tables` | 列出已注册表名、格式、路径与估计行数 |
| `.schema <table>` | 打印表的列名与推断/读取的 `LogicalType` |
| `.engine vectorized\|row` | 运行时切换向量化执行器 / 逐行火山基线引擎 |
| `.threads <n>` | 调整 Phase 4 并行度 |
| `.timer on\|off` | 开关每条查询后的耗时汇总打印 |
| `.explain <sql>` | 等价于 `EXPLAIN ANALYZE <sql>` |
| `.exit` / `.quit` | 退出 REPL |

### 7.3 终端表格排版规则
* 数值列（`Int32`/`Int64`/`Float64`/`Decimal64`）右对齐；字符串/日期/布尔列左对齐；
* `NULL` 显式渲染为灰色或字面量 `NULL`；
* `Decimal64` 按 `scale` 精确补零格式化（如 `Decimal64(15, 2)` 的 `12305` 渲染为 `123.05`）；
* 默认结果截断保护：终端显示超过 100 行时提示省略行数（批处理 `--format csv` 全量输出以便与 DuckDB 逐行 diff）。

---

## 8. 工程质量、错误处理与验收规范

### 8.1 错误处理与 `unsafe` 安全守则
* **统一错误类型 `EngineError`**：基于 `thiserror` 划分为 `LexError`、`ParseError`、`BindError`、`StorageError`、`ExecutionError`、`TypeError`、`IoError`。
* **精准定位**：前端错误强制携带 `Span { line: usize, col: usize, offset: usize }`，终端打印出错源码行与 `^` 指示符。
* **零 panic 规范**：`src/` 非测试代码热路径严禁裸 `.unwrap()` / `.expect()`，所有越界、除零、溢出、类型不匹配均须返回 `Err(EngineError)`。
* **`unsafe` 守则**：
  1. 全库仅允许 `src/execution/simd/` 模块包含 `unsafe`；
  2. 每处 `unsafe` 块上方必须写明 `// SAFETY:` 前置条件论证；
  3. 每个 AVX2 核函数必须同时配备安全标量等价函数，并在单元测试中执行包含非对齐长度（`len = 0, 1, 3, 7, 15, 16, 17, 2047, 2048`）与含 NULL 边界的随机对拍测试。

### 8.2 四阶段（Phase 1 ~ Phase 4）可量化验收门禁

| 阶段 | 核心交付范围 | 验收标准（Exit Criteria） |
| :--- | :--- | :--- |
| **Phase 1：底座与单表查询** | `types/` (`DataChunk`/`ColumnVector`/`ValidityMask`/`SelectionVector`/`Decimal64`/`Date32`), `storage/` (CSV + Parquet v60 低层扫描), `sql/` (Lexer/Parser/Binder), 简单 `SELECT/WHERE/LIMIT`, CLI/REPL | 1. 零 C++ 依赖完成 `cargo build`；<br>2. 在 REPL 中成功查询本地 100 万行 CSV 与 Parquet 并输出美观表格；<br>3. `Decimal64`/`Date32`/`Interval` 闰年与溢出单测全绿 |
| **Phase 2：分析算子与 TPC-H 正确性** | `HashAggregate`/`GlobalAggregate`, `HashJoin (Inner/Left)`, `Sort`/`TopN`, 隐式逗号连接支持, 逐行基线引擎 `RowVolcanoExecutor` | 1. 跑通标准 **TPC-H Q1、Q3、Q6**；<br>2. 在 SF0.1/SF1 数据集上与 DuckDB 逐行比对一致（整数/字符串/日期 **0 差异**，`Float64`/平均值相对误差 `< 1e-6`）；<br>3. `RowVolcano` 与 `Vectorized` 输出 100% 一致 |
| **Phase 3：RBO 优化器与可观测性** | `const_fold`, `predicate_push`（含 RowGroup 裁剪）, `projection_push`, `topn_fusion`, `join_reorder`, `EXPLAIN` / `EXPLAIN ANALYZE` | 1. TPC-H Q3 隐式连接自动融合为双 `HashJoin(Inner)`；<br>2. TPC-H Q6 展示 Parquet RowGroup 裁剪数 > 0 且仅读取必要 4 列；<br>3. 输出清晰的 `EXPLAIN ANALYZE` 微秒级终端树形图，开启 RBO 较 `--no-opt` 扫描量/耗时显著下降 |
| **Phase 4：SIMD、并行执行与压测交付** | AVX2 Filter 运行时分发核函数（+标量对拍）, Push-Based Pipeline + Morsel-Driven 线程池（适配 24 核）, 自动化压测脚本与火焰图 | 1. 在同一份 ≥600 万行（TPC-H SF1 `lineitem`）数据上产出「逐行基线 vs 单线程向量化 vs 向量化+RBO vs 多线程 AVX2 向量化 vs SQLite vs DuckDB」对比数据与柱状图；<br>2. 向量化较逐行基线实现 **≥ 10× 加速**；<br>3. 产出 `samply`/ETW CPU 火焰图与优化复盘笔记 |

### 8.3 TPC-H 核心验收 SQL 清单

#### Q1：Pricing Summary Report（测试 `Date32 - Interval(DAY)`、`Decimal64` 多列算术、`GROUP BY`、`ORDER BY`、`AVG`/`SUM`/`COUNT`）
```sql
SELECT
    l_returnflag,
    l_linestatus,
    SUM(l_quantity) AS sum_qty,
    SUM(l_extendedprice) AS sum_base_price,
    SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    AVG(l_quantity) AS avg_qty,
    AVG(l_extendedprice) AS avg_price,
    AVG(l_discount) AS avg_disc,
    COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;
```

#### Q3：Shipping Priority（测试隐式逗号连接、双路 `HashJoin`、谓词下推、Join 重排、`TopN` 融合）
```sql
SELECT
    l_orderkey,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue,
    o_orderdate,
    o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'BUILDING'
  AND c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate < DATE '1995-03-15'
  AND l_shipdate > DATE '1995-03-15'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate
LIMIT 10;
```

#### Q6：Forecasting Revenue Change（测试 `Date32 + Interval(YEAR)`、`BETWEEN` 展开、RowGroup 裁剪、AVX2 Filter、`GlobalAggregate`）
```sql
SELECT
    SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24;
```
