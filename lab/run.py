"""Build a standalone offline SQL optimizer explorer from fresh engine measurements."""
import argparse
import json
import platform
import random
import statistics
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from differential import reference, verify
from runtime import BIN, GENERATOR, ROOT, WORK, build, configure_output, run_sql, write_csv

REPORT = ROOT / "SQL优化实验室.html"
TEMPLATE = Path(__file__).with_name("report.html")
ROWS = 120_000
RG_ROWS = 5_000

EXAMPLES = [
    {
        "title": "按区域汇总折扣", "tag": "Parquet 行组裁剪",
        "source": "wide · 120,000 行 · 20 列 · 24 个行组",
        "sql": "SELECT region, COUNT(*) AS orders, SUM(price * discount) AS rebate\n"
               "FROM wide\n"
               "WHERE shipdate >= DATE '1994-01-01' AND shipdate < DATE '1996-01-01'\n"
               "  AND discount > 0.02\nGROUP BY region ORDER BY region",
        "keys": ["predicate", "projection"], "parallel": True,
        "hint": "切换谓词下推，观察 ParquetScan 的输出行数。日期按行组分布，只有与筛选区间重叠的行组需要解码。",
    },
    {
        "title": "价格最高的八笔订单", "tag": "TopN 与全排序",
        "source": "wide · 120,000 行 · 20 列 · 24 个行组",
        "sql": "SELECT id, region, price\nFROM wide WHERE region = 'ASIA'\n"
               "ORDER BY price DESC, id ASC LIMIT 8",
        "keys": ["predicate", "projection", "topn"], "parallel": False,
        "hint": "向量化执行时关闭 TopN，观察 Sort 与 Limit 的输入行数。逐行执行器仍按全排序后截取实现。",
    },
    {
        "title": "门店销售排行", "tag": "连接与聚合",
        "source": "orders · 1,200 行 × stores · 24 行 · CSV",
        "sql": "SELECT s.city, COUNT(*) AS orders, SUM(o.units) AS volume\n"
               "FROM orders o JOIN stores s ON o.store_id = s.id\n"
               "WHERE o.units >= 6 AND s.zone = 'East'\n"
               "GROUP BY s.city ORDER BY volume DESC, s.city LIMIT 5",
        "keys": ["predicate", "projection", "topn"], "parallel": False,
        "hint": "开启谓词下推后，两个输入会先过滤，等值条件也会进入哈希连接。比较 HashJoin 的输入规模和耗时。",
    },
]


def fixtures():
    WORK.mkdir(parents=True, exist_ok=True)
    parquet = WORK / "wide.parquet"
    subprocess.run([str(GENERATOR), "--out", str(parquet), "--rows", str(ROWS),
                    "--rg-rows", str(RG_ROWS)], check=True, cwd=ROOT)
    write_csv(WORK / "orders.csv", ["order_id", "store_id", "units", "pad"],
              [(i, i % 24, 1 + (i * 7) % 13, f"product-{i}") for i in range(1200)])
    write_csv(WORK / "stores.csv", ["id", "city", "zone"],
              [(i, f"Store-{i:02}", "East" if i % 3 == 0 else "West") for i in range(24)])
    return {"wide": parquet}, {"orders": WORK / "orders.csv", "stores": WORK / "stores.csv"}


def options(example):
    for family in ["row", "vectorized"] + (["parallel"] if example["parallel"] else []):
        for bits in range(1 << len(example["keys"])):
            enabled = [key for i, key in enumerate(example["keys"]) if bits & (1 << i)]
            if "predicate" in enabled:
                enabled += ["fold", "join"]
            yield family, bits, ",".join(enabled) or "none"


def measure(example, tables, repeat):
    sql = " ".join(example["sql"].splitlines())
    settings = list(options(example))
    random.Random(118).shuffle(settings)
    results = []
    for family, bits, passes in settings:
        threads = 4 if family == "parallel" else 1
        engine = "row" if family == "row" else "vectorized"
        samples = run_sql(tables, [sql] * (repeat + 1), engine, passes, threads)
        trace, = run_sql(tables, [sql], engine, passes, threads, profile=True)
        for sample in [*samples, trace]:
            if "error" in sample:
                raise RuntimeError(f"{example['title']} / {family} / {passes} / {sample['error']}")
        if trace["execution"] != family:
            raise RuntimeError(f"{family} 实际走了 {trace['execution']}，拒绝标注为目标计划")
        times = [sample["elapsed_ns"] for sample in samples[1:]]
        stable = all(identical(sample, trace) for sample in samples)
        results.append({**trace, "flags": bits, "samples_ns": times,
                        "median_ns": statistics.median(times), "stable": stable})
    results.sort(key=lambda r: (["row", "vectorized", "parallel"].index(r["execution"]), r["flags"]))
    base = results[0]
    for run in results:
        run["matches"] = run["stable"] and base["stable"] and identical(run, base)
    print(example["title"], f"{len(results)} 组配置，{sum(r['matches'] for r in results)} 组结果与基线一致", flush=True)
    return {**example, "runs": results}


def identical(a, b):
    return all(a[field] == b[field] for field in ("columns", "types", "rows"))


def compare_examples(examples, wide, pair):
    """Load only generated fixtures, then disable file access before evaluating the SQL."""
    import duckdb

    with duckdb.connect(":memory:") as db:
        db.read_parquet(str(wide["wide"])).create("wide")
        for name, path in pair.items():
            db.read_csv(str(path), header=True).create(name)
        db.execute("SET enable_external_access=false")
        for example in examples:
            truth = reference(db, example["sql"])
            example["reference"] = truth
            for result in example["runs"]:
                result["duckdb"] = all(result[k] == truth[k] for k in ("columns", "rows"))
                result["matches"] = result["matches"] and result["duckdb"]
    checks = [r["duckdb"] for ex in examples for r in ex["runs"]]
    print(f"样例对照 DuckDB，{sum(checks)} / {len(checks)} 组结果一致")


def write_report(data, target=REPORT):
    # Keep embedded JSON inert even when fixture labels or expressions contain HTML.
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")
    template = TEMPLATE.read_text(encoding="utf-8")
    if template.count("__LAB_DATA__") != 1:
        raise ValueError("实验室 HTML 模板缺少唯一数据标记")
    target.write_text(template.replace("__LAB_DATA__", payload), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", choices=["auto", "both", "sqlite", "duckdb"], default="auto")
    parser.add_argument("--seeds", nargs="+", type=int, default=[31, 91, 2026])
    parser.add_argument("--count", type=int, default=24, help="每个种子的差分 SQL 数量")
    parser.add_argument("--repeat", type=int, default=5, help="每组配置正式计时次数")
    parser.add_argument("--verify-only", action="store_true", help="仅对照外部数据库")
    parser.add_argument("--case", metavar="SEED:INDEX", help="复现一条差分 SQL")
    parser.add_argument("--inject-reference-drift", action="store_true",
                        help="仅在 --case 和 --oracle sqlite 下故意改变一份参考值，预期退出码为 1")
    parser.add_argument("--skip-build", action="store_true", help="使用现有 Release 程序")
    args = parser.parse_args()
    if args.count <= 0 or args.repeat <= 0 or len(set(args.seeds)) != len(args.seeds):
        parser.error("count 和 repeat 必须为正数，seeds 不可重复")
    index = None
    if args.case:
        try:
            seed, index = map(int, args.case.split(":"))
            if index < 0:
                raise ValueError
        except ValueError:
            parser.error("--case 需要 SEED:INDEX，INDEX 从 0 开始")
        args.seeds = [seed]
    if args.inject_reference_drift and (index is None or args.oracle != "sqlite"):
        parser.error("演示必须显式指定 --case SEED:INDEX --oracle sqlite")
    if not args.skip_build:
        build(samples=not (args.verify_only or args.case))
    if not BIN.exists():
        parser.error("缺少 Release 程序，请去掉 --skip-build")
    folder = WORK / ("replay" if args.case else "diff")
    if args.inject_reference_drift:
        folder = WORK / "demo"
        print("演示模式：故意修改参考结果，预期本次对照失败。")
    diff = verify(args.seeds, args.count, args.oracle, index, folder, inject=args.inject_reference_drift)
    if args.verify_only or args.case:
        return int(diff["failed"] > 0)
    wide, pair = fixtures()
    examples = [measure(ex, wide if i < 2 else pair, args.repeat)
                for i, ex in enumerate(EXAMPLES)]
    if "duckdb" in diff["versions"]:
        compare_examples(examples, wide, pair)
    data = {"examples": examples, "diff": diff, "repeat": args.repeat,
            "system": f"{platform.system()} {platform.machine()}",
            "time": datetime.now().astimezone().isoformat(timespec="seconds")}
    # Keep the raw evidence separately for tooling and UI tests.
    (WORK / "measurements.json").write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    write_report(data)
    print(REPORT)
    return int(diff["failed"] > 0 or any(not r["matches"] for ex in examples for r in ex["runs"]))


if __name__ == "__main__":
    configure_output()
    sys.exit(main())
