# SQL 优化实验室

打开 [SQL优化实验室.html](../SQL优化实验室.html) 可直接比较真实查询的执行计划、耗时与结果。这个单文件可离线查看，浏览器端仅切换已经测量的组合。页面不读取本地数据库，不监听端口，也不发送查询。重新运行生成器才会执行 SQL。

## 如何读懂一次实验

1. 在「按区域汇总折扣」里选择并行执行，展开 `ParquetScan`。这份样例有 24 个行组，日期过滤可以跳过 19 个。关闭谓词下推后，对比扫描输出和最终五行结果。
2. 在「价格最高的八笔订单」里选择向量化执行，切换 TopN。观察 `Sort` 和 `Limit` 如何变成单个 `TopN`，以及两条计划是否返回相同的八行。逐行引擎将 TopN 实现为全量排序后截取。
3. 在「门店销售排行」里展开连接节点，比较过滤条件在连接之前和之后生效时的输入行数。没有提取等值键时，连接算子将逐对判断剩余条件，节点名称不等于实际采用了哈希查找。
4. 「结果行」显示引擎输出。启用 DuckDB 后，可展开独立参考结果。「自动差分」可按种子、查询类别筛选，点击任一用例即可看到 SQL 和复现命令。

### 随附快照的测量结果

| 样例 | 数据 | 逐行关闭优化 | 向量化开启样例规则 | 配置数 |
| --- | --- | ---: | ---: | ---: |
| 按区域汇总折扣 | 120,000 行，20 列 Parquet | 79.37 ms | 4.92 ms，4 个工作线程 | 12 |
| 价格最高的八笔订单 | 同一份宽表 | 155.37 ms | 32.64 ms，单线程 | 16 |
| 门店销售排行 | 1,200 行订单和 24 行门店 CSV | 6.80 ms | 1.52 ms，单线程 | 16 |

上述数值来自 Windows AMD64 的一次 Release 构建。每组预热一次，正式执行五次，取中位数。页面可展开原始样本。查询计时含解析、绑定、规划和执行，排除进程启动、预先注册表和 JSON 序列化。缓存状态、后台负载和硬件会影响结果。这次没有复跑旧版 600 万行基准。

每个配置另外执行一次带计数器的查询，记录算子行数和时间，核验所有执行的输出。逐行计时包含每行采集开销，扣除了直接子算子的执行时间。向量化执行使用现有算子计数器。并行执行将各线程的扫描、过滤和聚合时间分别累加，聚合包含合并阶段，`Finalize` 汇总最终投影和排序等串行操作。各算子时间不能直接相加当作查询总耗时。

## 本机重新测量

在项目根目录运行，需要 Python 3.10 或更高版本、支持 Edition 2024 的 Rust 工具链及 Cargo 依赖。本机已缓存依赖时，生成器使用 `cargo build --offline --locked --release` 构建引擎和数据生成器。新环境首次使用可先执行 `cargo fetch --locked`。

```powershell
python lab/run.py
```

默认模式为 `--oracle auto`。它始终使用标准库 SQLite，当前 Python 可以导入 DuckDB 时自动加跑第二个参考库。若只有 SQLite，默认 72 条用例会产生 288 次对照，三个展示样例只核对引擎配置间的结果，页面不显示 DuckDB 参考值。选择 `--oracle both` 后，缺少 DuckDB 会明确报错。用下列命令可以复现完整的双库验证。DuckDB 安装在该项目的 `target` 目录，本段只临时设置当前进程的模块查找路径。

```powershell
# 当前 Python 无法导入 DuckDB 时才需要安装
python -m pip install --target target/lab-duckdb --only-binary=:all: duckdb==2.0.1

$previousPath = $env:PYTHONPATH
try {
    $env:PYTHONPATH = (Resolve-Path target/lab-duckdb).Path
    python lab/run.py --oracle both --repeat 5
} finally {
    $env:PYTHONPATH = $previousPath
}
```

生成器会重写项目根的实验室 HTML。测试数据与原始测量写到 `target/lab/`，包括 `wide.parquet`、`orders.csv`、`stores.csv`、`measurements.json` 和 `diff/summary.json`。直接查看随附 HTML 无需安装 Python、DuckDB 或 Rust。

## 用自己的查询采集计划

生成数据后可运行以下示例。CLI 支持本机只读 SELECT，输入目录和文件由调用方控制，请勿将 CLI 作为任意外部 SQL 的服务端。

```powershell
.\target\release\vec-sql.exe --register wide=target/lab/wide.parquet --engine vectorized --threads 4 --passes predicate,projection --profile-json -c "SELECT region, COUNT(*) AS n FROM wide WHERE shipdate >= DATE '1995-01-01' GROUP BY region ORDER BY region"
```

- `--passes` 支持 `none`、`all` 或以逗号分隔的 `fold,predicate,projection,topn,join`。规则按固定顺序执行。页面将常量折叠与连接重排并入谓词下推开关，CLI 可分别控制。谓词下推本身也会将跨表等值条件转为连接键，并初步选择构建侧。
- `--engine row` 用逐行执行器，`--engine vectorized` 用向量化执行器。并行扫描要求多行组 Parquet 聚合，`--threads` 设定上限。JSON 的 `execution` 和 `workers` 给出实际执行路径和工作线程数，无法并行时显示单线程回退。
- `--json` 输出 `columns`、`types`、`rows` 和 `elapsed_ns` 等字段。非空值用字符串保留整数和小数精度，NULL 使用 JSON 的 `null`。`--profile-json` 增加逻辑计划和按前序排列的算子数组 `nodes`，`depth` 表示缩进层级。未指定 `-c` 时，每个非空输入行是一条独立的 SELECT，每条返回一行 JSON。任一 SQL 报错会输出 `error` 并使进程最终以非零状态退出。

## 自动差分与失败复现

```powershell
python lab/run.py --verify-only --oracle sqlite
python lab/run.py --verify-only --oracle both --seeds 31 91 2026 --count 24
python lab/run.py --oracle sqlite --case 31:4
```

第二条需要当前 Python 能导入 DuckDB。`--count` 是每个种子的用例数，`--case` 接受种子和从零开始的编号。以上命令不覆盖 HTML。只在确认已构建最新 Release 可执行文件时使用 `--skip-build`。

[生成器](./differential.py) 用种子创建两张含重复连接键、未匹配行、中文、转义字符和 NULL 的小表。八类 SQL 模板覆盖范围过滤、分组、左连接、去重排序、条件表达式、子查询、内连接和空集聚合。排序条件包含稳定的决胜列。每条 SQL 在逐行及向量化执行器上分别开关全部优化，再与每个独立参考库逐列、逐行比对。参考库使用内存表。

随附报告对照 DuckDB 2.0.1 和 SQLite 3.50.4。3 个种子各生成 24 条 SQL，一共 72 条用例，四种引擎配置和两个参考库合计 576 次检查，未发现差异。三条固定展示查询另用 DuckDB 直接读取生成的 Parquet 和 CSV 核对，44 组配置均一致。这两套验证分别计数。

对照失败会使脚本以非零状态退出。查看 `target/lab/diff/summary.json`，每个失败对应一个自带两张输入表、SQL、模式、环境和预期及实际输出的 JSON。用 `python lab/replay.py <文件路径>` 在临时目录重放单个配置，追加 `--fresh-oracle` 可重新计算参考值。上面的 `--case` 则按种子重新生成用例并运行四种配置，输出到 `target/lab/replay/`。当前差分子集比较列名和有序行值，未比较不同数据库的类型名称，也未覆盖所有浮点、日期、定点数舍入或 SQL 方言差异。

[持续集成与单条重放指南](./持续集成与重放.md) 说明了 SQLite 快速检查、定期双库检查、工件下载及故意改变参考值后的复现步骤。两档检查均保留已有的 HTML 快照。

## 测试和后续建议

```powershell
cargo test --offline --locked --all-targets
python -B -m unittest discover -s lab -v
```

Rust 的 50 项测试覆盖查询回归、模式切换、JSON 错误和并行回退。Python 的 6 项测试验证真实 SQLite 对照、配置枚举、HTML 数据转义、差异记录、注入条件与独立文件重放。运行 Python 测试前请先构建 Release 引擎。

已用无头 Microsoft Edge 验收最终 HTML，检查了 3 个样例、各执行引擎与优化开关、算子树和逻辑计划及结果行三种视图、恢复默认、自动差分及筛选。1280、900、390 像素三种视口宽度均未发现脚本报错或页面横向溢出。

后续可为 DuckDB 加入随机定点数与日期表达式。性能实验值得增加不同选择率和行组大小的重复测量，单独报告样本离散程度和峰值内存。
