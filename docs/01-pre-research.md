# 01 - 向量化列式 SQL 查询引擎技术预研报告

> **项目定位**：`05-vectorized-sql-engine`（迷你版 DuckDB）  
> **已选架构路线**：**Rust Edition 2024 + 方案 A（DuckDB 风格自研列式内核）**  
> **编制日期**：2026-12-23  
> **文档状态**：预研完成，待确认进入 Phase 1 实施计划

---

## 1. 本地开发与硬件环境基线

以下基线基于当前工作区实际探测结果，作为所有依赖选型与性能设计的硬约束：

| 维度 | 实测结果 | 工程影响 |
| :--- | :--- | :--- |
| **Rust 工具链** | `rustc 1.100.1 (2026-11-25)` / `cargo 1.100.1` | 支持 Rust Edition 2024，LLVM 版本 `23.1.5` |
| **编译目标** | `x86_64-pc-windows-gnu` | GNU ABI，原生兼容 MSYS2 ucrt64 链接器 |
| **C/C++ 构建链** | 未安装 `cmake`、`clang++`、`cl`（仅 `msys64\ucrt64\bin\g++.exe`） | **严禁引入依赖 MSVC/CMake 的原生 C++ crate**，必须坚持纯 Rust 依赖 |
| **CPU 特性** | 24 逻辑核，AMD64，支持 `AVX2` 与 `AVX-512` 特性集 | 适合 256-bit AVX2 向量化与 Morsel-Driven 多线程调度；默认以 `AVX2` 为 SIMD 主路径 |
| **辅助脚本环境** | `Python 3.13.8`（含 `pandas 2.2.3`、内置 `sqlite3`） | `duckdb`、`pyarrow` 当前未安装；后续可在独立虚拟环境中安装以执行 TPC-H 数据生成（`CALL dbgen(sf=...)`）与真值对拍 |
| **仓库状态** | 仅含 `IDEA.md`，尚未执行 `git init` 与 Cargo 初始化 | 本文档与工程规范定稿前不生成源码与 `Cargo.toml` |

---

## 2. 背景与执行模型演进

分析型查询（OLAP）的核心瓶颈早已从磁盘 I/O 转移到 **CPU 流水线效率、分支预测命中率与缓存局部性（Cache Locality）**。现代数据库内核主要有三类执行模型：

```mermaid
flowchart LR
    subgraph V["1. 行式火山模型 (Row Volcano)"]
        V1["next() 逐行虚函数调用"] --> V2["Tuple 解释执行\n分支预测极差 / I-Cache 抖动"]
    end
    subgraph B["2. 向量化批处理 (Vectorized Batch)"]
        B1["next_chunk() 按批拉取\nVECTOR_SIZE = 2048"] --> B2["紧密列数组 + SelectionVector\nL1/L2 Cache 驻留 + SIMD"]
    end
    subgraph C["3. 编译执行 / JIT (HyPer/Umbra)"]
        C1["查询编译为 LLVM IR"] --> C2["原生机器码\n编译开销高 / 调试复杂"]
    end
    V -->|"消除调用开销 10~50x"| B
    B -.->|"极限场景对比"| C
```

### 2.1 三类执行模型对比

| 模型 | 代表系统 | 优势 | 劣势 |
| :--- | :--- | :--- | :--- |
| **逐行火山模型** | MySQL / PostgreSQL / SQLite | 实现简单、内存占用极低 | 每行触发多次虚函数分发（`next()`）、类型标签分支与指针解引用，IPC（每周期指令数）通常 < 0.8 |
| **向量化列式执行** | MonetDB/X100 / DuckDB / Velox / ClickHouse | 虚函数开销摊销 `2048×`；紧密同构列数组完美契合硬件预取与 SIMD；易于实现 `EXPLAIN ANALYZE` 算子剖面与调试 | 批内物化需要少量 L1/L2 缓存空间；需要精心处理 `SelectionVector` 穿透 |
| **编译执行 (JIT)** | HyPer / Umbra | 寄存器级融合，消除算子间物化 | 引入 LLVM 依赖极重（Windows 无 `cmake`/`cl` 环境几乎不可行）；短查询编译耗时反超执行耗时 |

### 2.2 为什么选择 `VECTOR_SIZE = 2048`

现代 x86-64 核心的 **L1d Cache 通常为 32 KB ~ 48 KB**，**L2 Cache 通常为 256 KB ~ 1 MB**。选取 `VECTOR_SIZE = 2048` 的定量依据如下：

* 单列定长 `i64` / `f64` / `Decimal64`（8 字节）批数据大小：`2048 × 8 B = 16 KB`，**单列即可完整驻留 L1d Cache**，2~3 列并发运算时仍处于 L1/L2 高速区间。
* 单列定长 `i32` / `Date32`（4 字节）批数据大小：`2048 × 4 B = 8 KB`，允许同时驻留输入、输出与选择向量。
* 选择向量 `SelectionVector`（`u32`，4 字节）满批大小：`2048 × 4 B = 8 KB`；若改为 `u16` 则为 `4 KB`（本规范采用 `u32` 与通用索引对齐，仅占 8 KB，仍远小于 L1d）。
* 空值位图 `ValidityMask`（`2048 bit`）：`2048 / 8 = 256 B`（恰好 4 个 64B Cache Line），极其紧凑。
* 虚函数分发摊销：1000 万行数据仅需 `~4,883` 次算子调用，对比逐行模型 `10,000,000` 次下降 **3 个数量级**。

> **结论**：本项目不引入 LLVM JIT，聚焦 **向量化列式执行（`VECTOR_SIZE = 2048`）** 作为核心架构，并保留一份轻量**逐行火山基线引擎（Row Volcano）**用于同数据公平对照实验。

---

## 3. 业界引擎架构横向对比

| 引擎 | 语言 | 内存列布局 | Filter 零拷贝策略 | 并行执行模型 | 字符串存储优化 | 对本项目的核心借鉴 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **DuckDB** | C++11 | `Vector`（`Flat` / `Constant` / `Dictionary` / `Sequence`）+ `ValidityMask` | **`SelectionVector`**（原位索引数组，不搬运列数据） | **Push-Based Pipeline + Morsel-Driven** | 16B `string_t`（前 4B 前缀 + ≤12B 内联） | `DataChunk` + 三态向量 + `SelectionVector` + `Source→Op→Sink` 管道 |
| **Velox** | C++20 | Arrow 兼容变体（`Flat` / `Constant` / `Dictionary`） | `SelectivityVector`（位图）+ 字典包裹 | Driver / Pipeline 异步任务调度 | 16B `StringView`（前 4B 前缀 + ≤12B 内联） | 向量化表达式求值与位图/选择向量协同策略 |
| **DataFusion** | Rust | `arrow-rs` `RecordBatch`（不可变缓冲） | `BooleanArray` + `filter` 算子物化拷贝 | Pull-Based Partitioned Stream | Arrow `StringViewArray` (German String) | Rust 类型安全的 `LogicalPlan` / RBO Pass 组织与 Trait 设计 |
| **RisingLight** | Rust | 轻量自研 `DataChunk`（复用 Arrow 数组概念） | `BitVec` 可见性位图 | Tokio 异步 Stream / 批处理管道 | 连续变长数组 | 教学级简洁 Rust SQL 引擎代码组织 |
| **本项目目标** | **Rust 2024** | **自研 `DataChunk` + `ColumnVector`（`Flat`/`Constant`/`Dictionary`）+ `ValidityMask`** | **`SelectionVector`（`u32` 递增索引数组）** | **Phase 1–3 Pull-Based → Phase 4 Push-Based + Morsel-Driven** | **Phase 1–2 连续 `StringBuffer` → Phase 4 可选 16B `GermanString`** | 取 DuckDB 内存与执行精华 + Rust 安全工程体系 |

---

## 4. 关键架构决策记录（ADR-001 ~ ADR-007）

### ADR-001：语言与工具链 —— Rust Edition 2024 + 纯 Rust 依赖
* **背景**：本机已安装 `rustc 1.100.1` / `cargo 1.100.1`（`x86_64-pc-windows-gnu`），但未安装 `cmake`、`clang++`、`cl`。
* **决策**：采用 **Rust Edition 2024**，依赖树严格优先纯 Rust crate，避免需要 `cc` / `cmake` / `bindgen` 编译 C++ 的依赖（例如不引入 `duckdb-rs` bundled、不引入 RocksDB/OpenSSL）。
* **可选依赖白名单**（Phase 按需逐个引入）：
  * `parquet = { version = "60", default-features = false, features = ["snap", "flate2", "zstd"] }`（注：需验证 `zstd` 是否触发 C 编译；若触发 `zstd-sys` 失败则优先启用纯 Rust 编解码特性 `snap` / `flate2` / `lz4` 或 `base_default`）；
  * `thiserror`（结构化错误定义）、`rustyline`（交互式 REPL 行编辑与历史）、`comfy-table` 或手写轻量 Unicode 对齐表格渲染、`rayon` 或自研轻量线程池（Phase 4 Morsel 调度器优先自研基于 `std::thread::scope` + `crossbeam-queue` / `AtomicUsize` 工作窃取队列，以便精准控制任务粒度与线程剖面）。
* **权衡**：放弃 C++20 生态里的成熟基准库，但获得极佳的内存安全、跨模块重构信心和零配置构建体验。

### ADR-002：列式内存底座 —— 方案 A（DuckDB 风格自研）vs 方案 B（`arrow-rs`）
* **背景**：`IDEA.md` 同时提及可直接对接 `arrow`/`parquet` 或纯手写 `DataChunk`。
* **决策（已由项目负责人确认）**：选择 **方案 A（DuckDB 风格内核自研）**。
  * 自研 `DataChunk`、`ColumnVector`（`Flat` / `Constant` / `Dictionary`）、`ValidityMask` 与 `SelectionVector`。
  * **拒绝方案 B（`arrow-rs` `RecordBatch`）的原因**：Arrow 数组面向跨进程零拷贝交换，天然是不可变缓冲区；做 `WHERE` 过滤时标准做法是调用 `arrow::compute::filter` 分配并拷贝新数组，难以原汁原味实现 DuckDB 式的 `SelectionVector` 原位零拷贝穿透与 `Constant`/`Dictionary` 统一向量协议。
* **代价与缓解**：前期需自行维护列式容器与类型分派宏（约 800~1200 行核心底座代码），但通过严格的单元测试与不变量断言（`debug_assert!`）可控，且技术含金量最高。

### ADR-003：SQL 前端 —— 手写 Lexer + Recursive Descent + Pratt 解析器
* **背景**：可选自研前端或直接引入 `sqlparser-rs`。
* **决策**：**手写 Lexer（保留行列号 `Span`）+ 递归下降语法解析 + Pratt 运算符优先级表达式解析**。
* **权衡**：
  * 劣势：相比 `sqlparser-rs` 初期多耗费约 2~3 天工作量，且不会一次性覆盖 SQL:2016 冷门语法。
  * 优势：完整掌握词法/语法/AST/Binder 链路；AST 结构与本项目 `LogicalType`/`LogicalPlan` 1:1 精准对应，无冗余转换层；报错信息可精准到行列号与波浪线指示，零外部大依赖。

### ADR-004：存储层与文件扫描 —— `parquet` v60 低层解码 + 零拷贝 CSV Scanner
* **背景**：本地需要高速查询大规模 Parquet 与 CSV 文件。截至 2026 年，官方 Apache Parquet Rust 实现 `parquet` crate 已演进至 **`v60.x`**（`apache/arrow-rs` 主线）。
* **决策**：
  1. **Parquet 读取**：引入 `parquet = "60"` 且设置 **`default-features = false`（明确禁用 `arrow` feature）**，直接使用低层 `SerializedFileReader`、`RowGroupMetaData` 与 `ColumnReader` API，按列将原始值与 Definition Level 逐批解码直接写入自研 `ColumnVector`。
  2. **RowGroup 裁剪**：读取每个 RowGroup 的 `ColumnChunkMetaData::statistics()`（Min/Max、Null Count），将下推的 `TableFilter`（如 `l_shipdate >= DATE '1994-01-01'`、`l_discount BETWEEN 0.05 AND 0.07`）转化为三态判定（`AllSkip` / `AllPass` / `Partial`），实现整块跳过无关 RowGroup 与页面。
  3. **CSV 读取**：手写基于定长分块读取 / `memmap2`（或 `BufReader` 大缓冲 4 MB）的零拷贝 CSV Scanner。Phase 1 先实现严谨的引号/转义处理与前 `N = 1000` 行 Schema 自动推断（支持显式 Schema 覆盖），Phase 4 支持按换行边界切分多 Byte Range 并行扫描。
* **风险点**：`parquet` v60 中若某压缩编解码器（如 `zstd`）需要 C 编译，构建前需确认纯 Rust 特性集；对于 TPC-H 生成的 Parquet 文件，默认可指定 `SNAPPY` 或 `UNCOMPRESSED` / `GZIP` 保障兼容性。

### ADR-005：SIMD 向量化加速策略 —— 稳定版 `std::arch::x86_64` AVX2 运行时分发
* **背景（2026 生态核实）**：截至 2026 年，Rust 标准库的 `std::simd`（`portable_simd`）**仍处于 Nightly-only 状态，尚未进入 Stable**。
* **决策**：坚持在 **Stable Rust `1.100.1`** 上构建，采用**双层 SIMD 架构**：
  1. **基线层（100% Safe Rust）**：编写无分支（Branchless）的紧凑循环，帮助 LLVM 23.1.5 自动向量化（Auto-Vectorization），同时作为所有 AVX2 核函数的真值对拍基准（Oracle）。
  2. **加速层（`std::arch::x86_64` AVX2 Intrinsics + 运行时分发）**：
     * 启动/算子初始化时通过 `std::arch::is_x86_feature_detected!("avx2")` 检测指令集（本机 AMD64 已验证支持）。
     * 在独立 `src/execution/simd/` 模块内编写 `#[target_feature(enable = "avx2")]` 核函数，例如对 `i32`/`i64`/`f64`/`Date32`/`Decimal64` 使用 `_mm256_cmpgt_epi64` / `_mm256_cmp_pd` 产生比较掩码，再通过 `_mm256_movemask_pd` / `_mm256_movemask_epi8` 转为标量位掩码，用 `mask.trailing_zeros()` + `mask &= mask - 1` 无分支高速提取命中索引写入 `SelectionVector`。
     * 对于非 x86_64 平台或未命中 AVX2 的环境，无缝回退至基线层；后续如需跨 ARM NEON 便携，可局部评估引入 `wide` crate。
* **约束**：禁止切到 Nightly 使用 `std::simd`；所有 `unsafe` 必须局限于 `simd` 模块并附带 `// SAFETY:` 证明与随机 fuzz 对拍测试。

### ADR-006：执行调度演进路径 —— Pull-Based 起步，Push-Based + Morsel-Driven 进阶
* **背景**：一次性实现完整 Push-Based Pipeline + Work-Stealing 调度器会显著拉长 Phase 1–2 的首个端到端反馈周期。
* **决策**：分两阶段平滑演进：
  * **Phase 1 ~ Phase 3（Pull-Based 向量化引擎）**：采用简洁的 `PhysicalOperator::next_chunk() -> Result<Option<DataChunk>>` 接口，快速验证列式内存、`SelectionVector`、HashJoin、HashAggregate、RBO 优化器及 TPC-H 正确性。
  * **Phase 4（Push-Based Pipeline + Morsel-Driven Parallelism）**：引入 DuckDB 风格的执行管道模型，将查询拆分为由 Pipeline Breaker（`HashBuild`、`HashAggregateSink`、`Sort/TopN`）分隔的若干 `Pipeline`，每个 `Pipeline` 遵循 `Source → Operator* → Sink` 推模式。调度器按 **Morsel**（如 1 个 Parquet RowGroup 或 65,536 行 CSV 字节块）为单位由 24 个逻辑核上的工作线程动态原子窃取，每个线程持有独立的局部聚合表/局部结果，收尾阶段做 Merge/Finalize。
* **权衡**：多一次执行器接口抽象演进，但保证了 Phase 1–3 极低心智负担，且物理算子内核（表达式求值、SIMD 过滤、哈希探针、累加函数）在 Pull 与 Push 两种调度下可 100% 复用。

### ADR-007：TPC-H 精度、日期与隐式 Join 关键坑点预研
为了确保 Phase 2 **TPC-H Q1、Q3、Q6 与 DuckDB 逐行核对 0 差异**，预研阶段提前锁定三个最容易踩坑的语义细节：

1. **定点数 `Decimal64` + `i128` 累加器**：
   * TPC-H 的 `l_extendedprice`、`l_discount`、`l_tax`、`l_quantity` 均为 `DECIMAL(15, 2)` 等定点数。
   * 若直接转 `f64` 做千万级 `SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax))`，浮点舍入误差会导致末尾小数与 DuckDB 对不上。
   * **决策**：内核原生提供 `Decimal64 { precision: u8, scale: u8 }`（底层 `i64`，可无损表示 ≤18 位十进制精度），乘法中间结果与 `SUM` 聚合累加器使用 **`i128`** 防溢出，仅在最终展示或显式 Cast 时按标度格式化输出。
2. **日期 `Date32` 与日历感知 `Interval`**：
   * TPC-H Q1 涉及 `DATE '1998-12-01' - INTERVAL '90' DAY`；
   * TPC-H Q6 涉及 `DATE '1994-01-01' + INTERVAL '1' YEAR`；
   * TPC-H Q3 涉及 `DATE '1995-03-15'` 字符串字面量转日期。
   * **决策**：`Date32` 存储为自 `1970-01-01` 起的带符号天数（`i32`，采用 Howard Hinnant 纯整数公历转换算法，零第三方时间库依赖）；`Interval` 区分 `months: i32` 与 `days: i32`（**严禁将 `INTERVAL '1' YEAR` 粗暴等价为 `+365` 天**，必须正确处理闰年如 `1996-02-29` 月末回退语义）。
3. **隐式逗号连接（Comma Join）与谓词融合**：
   * 标准 TPC-H Q3 写法为：
     ```sql
     FROM customer, orders, lineitem
     WHERE c_mktsegment = 'BUILDING'
       AND c_custkey = o_custkey
       AND l_orderkey = o_orderkey
       AND o_orderdate < DATE '1995-03-15'
       AND l_shipdate > DATE '1995-03-15'
     ```
   * **决策**：Parser 原生支持 `FROM a, b, c` 解析为左深 `CrossJoin(CrossJoin(a, b), c)`，由 RBO 优化器执行 **Filter Pushdown + Join Extraction** 将 `c_custkey = o_custkey`、`l_orderkey = o_orderkey` 自动融合为两路 `HashJoin(Inner)`，并将单表过滤条件下推到各自 Scan 算子源头。这同时是 `EXPLAIN ANALYZE` 最具展示价值的优化案例之一。

---

## 5. 核心性能瓶颈预判与应对策略

### 5.1 字符串列内存管理
* **Phase 1–2（简单高效）**：采用连续平铺 `StringBuffer { data: Vec<u8>, offsets: Vec<u32> }`（长度 `n` 的向量对应 `n + 1` 个 offset），完全消除 `Vec<String>` 的每行堆分配与指针追踪开销。
* **Phase 4（可选进阶优化）**：升级为 16 字节定长 **German String / StringView**（4B `len` + 4B `prefix` + 8B 内联尾字节或缓冲指针）。长度 `≤ 12B` 的短字符串（如 TPC-H 的 `'BUILDING'`、`'MAIL'`、`'SHIP'`）直接内联在向量槽内，等值与前缀比较无需访问堆外数据缓冲。

### 5.2 `SelectionVector` 穿透与紧凑化（Compaction）阈值
* **问题**：过滤后携带 `SelectionVector` 可零拷贝传递，但经过多层高选择率或极低选择率算子后，会出现两类退化：
  1. 跨批输出极稀疏（例如连续 20 个批每批仅剩 30 行），导致后续 `HashJoin` / `HashAgg` 批摊销效率暴跌；
  2. 链式 `Dictionary` 包裹层次过深，产生多层间接寻址。
* **应对策略**：
  * **单层展平**：连续两次 Filter 时直接原地交集/重写 `SelectionVector`（`sel[i] = prev_sel[hit_idx]`），避免嵌套 `Dictionary`。
  * **按需紧凑化**：算子输出侧若 `sel.len() == chunk.capacity` 则直接清掉 `SelectionVector` 回到无选择向量快速路径；若 `sel.len() == 0` 立即跳过后续所有算子；在跨算子/Pipeline Breaker（`HashBuild`、`Sort`、`TopN`）及选择率极低（如 `< 5%` 且未满批）时允许触发 `CompactBuffer` 合并成饱满的 `2048` 行批。

### 5.3 开放定址哈希表（Hash Table）设计
`HashAggregate` 与 `HashJoin` 的性能核心是哈希表缓存命中率，严禁在热路径直接使用 `std::collections::HashMap`（SipHash 过慢且结构不紧凑）：
* **哈希函数**：选用快速非加密哈希（`FxHash` / `wyhash` 风格的乘异或混合），按列向量化批量计算 hash 数组（SIMD 友好）。
* **存储布局**：开放定址 + 线性探测（Linear Probing），控制最大负载因子 **≤ 50%**；每个桶维护 **1 字节或 2 字节 Hash Salt/Tag**，探测时先比对紧凑 Tag 数组，99% 的不匹配无需触碰键Payload 缓存行。
* **Join 冲突链**：Build Side 允许重复键（1:N Join），采用扁平数组 + `next: Vec<u32>` 侵入式索引链表（替代 `Vec<Vec<RowId>>`），消除海量小堆分配。
* **无分组全局聚合特化**：TPC-H Q6 无 `GROUP BY` 键，直接走标量/向量化寄存器累加快速路径，绕过哈希表。

### 5.4 Windows 平台性能剖析（Profiling）方案
* **已知限制**：Linux 上常用的 `perf` 不可用，`cargo-flamegraph` 在 Windows 上默认依赖 `dtrace`（或旧版 `blondie`），权限与符号解析偶有障碍。
* **推荐组合方案**：
  1. **内置 `EXPLAIN ANALYZE` 微秒级剖面树**：每个算子用 `std::time::Instant` 记录独占耗时与累计输入/输出行数、被裁剪 RowGroup 数，零外部依赖即可定位粗粒度瓶颈。
  2. **外部采样火焰图**：优先使用 **`samply`**（跨平台，Windows 基于 ETW，自动打开 Firefox Profiler 交互火焰图，直接解析 Rust symbols），或使用 `cargo-flamegraph` 配合管理员权限 ETW 后端生成 SVG 火焰图用于 README 展示。
  3. **基准对比验证**：在独立 Python venv 中安装 `duckdb` 生成 TPC-H SF0.1 / SF1 数据集（Parquet & CSV），用同一套 SQL 同时对比：
     * 本引擎 `row`（逐行火山基线）
     * 本引擎 `vectorized`（单线程向量化 + RBO）
     * 本引擎 `vectorized + parallel`（24 核 Morsel-Driven 并行 + AVX2）
     * Python 内置 `sqlite3`
     * `DuckDB`

---

## 6. 预研总结与风险矩阵

| 风险项 | 等级 | 缓解措施 |
| :--- | :---: | :--- |
| `parquet` v60 某些压缩特征触发 C 编译（无 MSVC/CMake） | 中 | 禁用 `default-features` 与 `arrow`，先启用纯 Rust 编解码并在 Phase 1 首日 `cargo build` 验证 |
| `Decimal` / `Date` 边界语义导致与 DuckDB 对拍偏差 | 高 | Phase 1 即建立 `Decimal64 + i128` 与 Hinnant 公历 + 日历 `Interval` 单元测试，覆盖闰年与负值 |
| 手写 CSV Scanner 引号/换行/CRLF (`\r\n`) 边界 Bug | 中 | Windows 本地必须同时兼容 `\n` 与 `\r\n` 行尾；构造包含逗号、引号转义与 NULL 空串的测试夹具 |
| `unsafe` AVX2 Intrinsics 引入越界/未对齐 UB | 高 | 限制在 `simd/` 模块；使用非对齐加载（`_mm256_loadu_*`）；与安全标量函数做随机全量对拍测试 |
| `SelectionVector` 与 `ValidityMask` 组合漏判 NULL | 高 | 在 `DataChunk` 层建立统一 `debug_assert_invariants()`；所有表达式与算子覆盖含 NULL 与带 `SelectionVector` 交叉用例 |
| Phase 4 多线程加速比受 CSV 单文件 I/O 或小表锁竞争限制 | 中 | 使用 ≥ SF1（~600 万行 `lineitem`）压测；线程局部聚合表零锁运行，仅在 Sink 收尾期合并 |
