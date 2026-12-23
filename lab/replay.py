"""Re-execute one saved comparison without regenerating its data, query or expected rows."""
import argparse
import json
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

from differential import (MODES, SCHEMAS, databases, first_difference,
                          prepare_inputs, reference, result_fields)
from runtime import BIN, build, configure_output, run_sql


def load_record(path):
    record = json.loads(Path(path).read_text(encoding="utf-8"))
    if record.get("format") != "vec-sql/failure-v1":
        raise ValueError("需要包含原始表的 vec-sql/failure-v1 文件")
    if (record["engine"], record["passes"]) not in MODES or record["threads"] != 1:
        raise ValueError("文件的执行配置不受支持")
    if record["oracle"] not in ("sqlite", "duckdb"):
        raise ValueError("文件的参考数据库不受支持")
    if {key: pair[0] for key, pair in record["tables"].items()} != SCHEMAS:
        raise ValueError("输入表结构与此版本不匹配")
    head = record["sql"].lstrip().split(None, 1)
    if not head or head[0].upper() not in ("SELECT", "WITH"):
        raise ValueError("只允许回放 SELECT 或 WITH 查询")
    return record


def replay(record, fresh=False):
    """Run the specified mode exactly once. Never execute a command stored in the report."""
    with ExitStack() as stack:
        refs = {}
        if fresh:
            refs, _ = databases(record["oracle"], stack)
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="vec-sql-replay-")))
        paths = prepare_inputs(record["tables"], root, refs)
        expected = record["expected"]
        if fresh:
            expected = reference(refs[record["oracle"]], record["sql"])
        result, = run_sql(paths, [record["sql"]], record["engine"], record["passes"],
                          record["threads"])
        actual = result_fields(result)
    return {"matches": expected == actual, "actual_reproduced": actual == record["actual"],
            "expected": expected, "actual": actual, "difference": first_difference(expected, actual)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("record", type=Path, help="单个 failure-*.json，须来自可信来源")
    parser.add_argument("--skip-build", action="store_true", help="直接使用已构建的 Release 程序")
    parser.add_argument("--fresh-oracle", action="store_true", help="按保存的输入重新计算参考值")
    args = parser.parse_args()
    try:
        record = load_record(args.record)
        if not args.skip_build:
            build(samples=False)
        if not BIN.is_file():
            parser.error("未找到 Release 程序，请去掉 --skip-build")
        result = replay(record, args.fresh_oracle)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        parser.error(str(exc))
    print(f"{record['seed']}:{record['index']}  {record['engine']} / {record['passes']}"
          f"  {record['oracle']}  {'重新计算参考值' if args.fresh_oracle else '使用保存的参考值'}")
    print(record["sql"])
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["matches"] else 1


if __name__ == "__main__":
    configure_output()
    sys.exit(main())
