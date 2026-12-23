"""Reproducible SELECT differential checks against independent in-memory databases."""
import json
import os
import platform
import random
import sqlite3
import subprocess
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

from runtime import ROOT, WORK, run_sql, write_csv

MODES = [("row", "none"), ("row", "all"), ("vectorized", "none"), ("vectorized", "all")]
KINDS = [
    "范围过滤",
    "分组聚合",
    "左连接",
    "去重排序",
    "条件表达式",
    "子查询",
    "内连接",
    "空集聚合",
    "右连接",
    "CTE多步",
    "标量函数",
    "去重计数",
    "窗口函数",
    "重名与日期边界",
]
SCHEMAS = {
    "sales": "id BIGINT, k BIGINT, qty BIGINT, label VARCHAR, tag VARCHAR, dt VARCHAR",
    "dim": "did BIGINT, dk BIGINT, weight BIGINT, tag VARCHAR",
}


def tables(seed):
    rng = random.Random(seed)
    boundary_dates = ["1996-02-29", "1997-02-28", "1998-12-31", "2000-02-29", "1995-03-15"]
    # NULLs, duplicate groups, duplicate dimension keys, orphaned FKs, duplicate col names, leap dates.
    facts = [
        (
            i,
            rng.randrange(11),
            None if i % 7 == 0 else rng.randrange(-80, 151),
            rng.choice(["blue", "red", "绿", "o'neil", 'a,"b"']),
            rng.choice(["S1", "S2", "s3"]),
            rng.choice(boundary_dates),
        )
        for i in range(1, 98)
    ]
    dims = [
        (i, i % 8, rng.randint(1, 6), rng.choice(["D1", "D2"]))
        for i in range(1, 13)
    ]
    return {"sales": (SCHEMAS["sales"], facts), "dim": (SCHEMAS["dim"], dims)}


def prepare_inputs(dataset, root, refs):
    paths = {}
    for name, (schema, rows) in dataset.items():
        fields = [s.strip().split()[0] for s in schema.split(",")]
        paths[name] = root / f"{name}.csv"
        write_csv(paths[name], fields, rows)
        for db in refs.values():
            db.execute(f"DROP TABLE IF EXISTS {name}")
            db.execute(f"CREATE TABLE {name} ({schema})")
            db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in fields)})", rows)
    return paths


def environment(versions):
    def command(*args):
        try:
            proc = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=10)
            return proc.stdout.strip() if proc.returncode == 0 else None
        except (OSError, subprocess.TimeoutExpired):
            return None

    status = command("git", "status", "--porcelain")
    return {"utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "system": platform.system(), "arch": platform.machine(),
            "python": platform.python_version(), "oracles": versions,
            "rustc": command("rustc", "--version"), "cargo": command("cargo", "--version"),
            "revision": os.environ.get("GITHUB_SHA") or command("git", "rev-parse", "HEAD"),
            "dirty": status != "" if status is not None else None,
            "ci_run": os.environ.get("GITHUB_RUN_ID"), "build": "release"}


def first_difference(expected, actual):
    if "error" in actual or "oracle_error" in expected:
        return {"field": "execution", "expected": expected.get("oracle_error"),
                "actual": actual.get("error")}
    for key in ("columns", "rows"):
        if key not in actual:
            return {"field": key, "missing": True}
        left, right = expected[key], actual[key]
        if len(left) != len(right):
            return {"field": key + ".length", "expected": len(left), "actual": len(right)}
        for i, (a, b) in enumerate(zip(left, right)):
            if a != b:
                if key == "rows" and len(a) == len(b):
                    j = next(j for j, pair in enumerate(zip(a, b)) if pair[0] != pair[1])
                    return {"field": f"rows[{i}][{j}]", "column": expected["columns"][j],
                            "expected": a[j], "actual": b[j]}
                return {"field": f"{key}[{i}]", "expected": a, "actual": b}
    return None


def result_fields(result):
    return {k: v for k, v in result.items() if k in ("columns", "rows", "error")}


def query(seed, index):
    # Each case is independently addressable, even if a preceding case fails.
    rng = random.Random(f"{seed}:{index}")
    lo = rng.randrange(-40, 50)
    hi = lo + rng.randint(10, 90)
    n = rng.randint(3, 13)
    skip = rng.randint(0, 3)
    k = rng.randrange(1, 9)
    value = rng.choice(["blue", "red", "绿", "o''neil"])
    direction = rng.choice(["ASC", "DESC"])
    sql = [
        f"SELECT id, qty, label FROM sales WHERE qty BETWEEN {lo} AND {hi} ORDER BY qty {direction}, id LIMIT {n} OFFSET {skip}",
        f"SELECT k, COUNT(*) AS cnt, SUM(qty) AS total, MIN(qty) AS low, MAX(qty) AS high FROM sales WHERE id > {n} GROUP BY k HAVING COUNT(*) >= {k} ORDER BY k",
        f"SELECT s.id AS left_id, d.did AS right_id, d.weight AS w FROM sales s LEFT JOIN dim d ON s.k = d.dk AND d.weight >= {k} WHERE s.id > {n} ORDER BY s.id, d.did LIMIT {n}",
        f"SELECT DISTINCT s.k FROM sales s WHERE s.qty > {lo} ORDER BY s.k {direction} LIMIT {n}",
        f"SELECT id, CASE WHEN qty IS NULL THEN 0 WHEN qty >= {hi} THEN qty * 2 ELSE qty + {k} END AS band FROM sales WHERE label <> '{value}' ORDER BY id LIMIT {n}",
        f"SELECT x.id, x.ext FROM (SELECT id, qty * {k} AS ext FROM sales) x WHERE x.ext > {lo} ORDER BY x.ext {direction}, x.id LIMIT {n}",
        f"SELECT s.k AS category, SUM(s.qty * d.weight) AS units, COUNT(s.qty) AS cnt FROM sales s JOIN dim d ON s.k = d.dk WHERE s.qty >= {lo} GROUP BY s.k ORDER BY category",
        f"SELECT COUNT(*) AS cnt, COUNT(qty) AS valid, SUM(qty) AS total, MAX(qty) AS high FROM sales WHERE id < {-n}",
        f"SELECT s.id AS left_id, d.did AS right_id, d.weight AS w FROM sales s RIGHT JOIN dim d ON s.k = d.dk AND s.id > {n} ORDER BY d.did, s.id LIMIT {n}",
        f"WITH base AS (SELECT id, k, qty FROM sales WHERE qty IS NOT NULL), grp AS (SELECT k, SUM(qty) AS sq FROM base GROUP BY k) SELECT g.k, g.sq, d.did FROM grp g LEFT JOIN dim d ON g.k = d.dk ORDER BY g.k, d.did LIMIT {n}",
        f"SELECT id, COALESCE(qty, -1) AS q, SUBSTRING(COALESCE(label, 'x'), 1, 2) AS p, LOWER(tag) AS lo, UPPER(tag) AS hi FROM sales WHERE id > {n} ORDER BY id LIMIT {n}",
        f"SELECT k, COUNT(DISTINCT qty) AS dq, COUNT(DISTINCT label) AS dl, COUNT(*) AS cnt FROM sales WHERE id > {skip} GROUP BY k ORDER BY k",
        f"SELECT id, k, qty, ROW_NUMBER() OVER (PARTITION BY k ORDER BY qty DESC, id ASC) AS rn, RANK() OVER (PARTITION BY k ORDER BY qty DESC) AS rk, DENSE_RANK() OVER (PARTITION BY k ORDER BY qty DESC) AS drk, SUM(qty) OVER (PARTITION BY k) AS psum FROM sales WHERE qty IS NOT NULL ORDER BY k, rn LIMIT {n}",
        f"SELECT s.id, s.tag AS stag, d.tag AS dtag, CAST(s.dt AS VARCHAR) AS dt FROM sales s JOIN dim d ON s.k = d.dk WHERE CAST(s.dt AS VARCHAR) = '1996-02-29' OR CAST(s.dt AS VARCHAR) = '2000-02-29' ORDER BY s.id, d.did LIMIT {n}",
    ]
    slot = index % len(KINDS)
    return KINDS[slot], sql[slot]


def databases(mode, stack):
    refs, versions = {}, {}
    if mode in ("duckdb", "both", "auto"):
        try:
            import duckdb
        except ImportError as exc:
            if mode != "auto":
                raise RuntimeError("找不到 DuckDB。检查当前 Python 环境或显式使用 --oracle sqlite") from exc
        else:
            refs["duckdb"] = duckdb.connect(":memory:", config={"enable_external_access": "false"})
            versions["duckdb"] = duckdb.__version__
    if mode in ("sqlite", "both", "auto"):
        refs["sqlite"] = sqlite3.connect(":memory:")
        versions["sqlite"] = sqlite3.sqlite_version
    for db in refs.values():
        stack.callback(db.close)
    return refs, versions


def reference(db, sql):
    cursor = db.execute(sql)
    return {"columns": [c[0] for c in cursor.description],
            "rows": [[None if cell is None else str(cell) for cell in row]
                     for row in cursor.fetchall()]}


def verify(seeds, count, oracle, case=None, folder=WORK / "diff", inject=False):
    if inject and (case is None or oracle != "sqlite"):
        raise ValueError("参考结果偏差演示只适用于单个 SQLite 用例")
    folder = Path(folder)
    failures = []
    categories = {name: {"cases": 0, "checks": 0, "failed": 0} for name in KINDS}
    cases = []
    with ExitStack() as stack:
        refs, versions = databases(oracle, stack)
        host = environment(versions)
        for seed in seeds:
            root = folder / str(seed)
            dataset = tables(seed)
            paths = prepare_inputs(dataset, root, refs)
            indices = [case] if case is not None else list(range(count))
            inputs = [query(seed, i) for i in indices]
            statements = [sql for _, sql in inputs]
            (root / "queries.sql").write_text(";\n".join(statements) + ";\n", encoding="utf-8")
            outputs = {}
            for engine, passes in MODES:
                try:
                    outputs[engine, passes] = run_sql(paths, statements, engine, passes)
                except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
                    outputs[engine, passes] = [{"error": str(exc)} for _ in statements]
            for slot, (category, sql) in enumerate(inputs):
                index = indices[slot]
                stats = categories[category]
                stats["cases"] += 1
                case_data = {"seed": seed, "index": index, "kind": category, "sql": sql,
                             "checks": 0, "failed": 0}
                for name, db in refs.items():
                    try:
                        expected = reference(db, sql)
                    except Exception as exc:
                        expected = {"oracle_error": str(exc)}
                    original = None
                    if inject and "rows" in expected:
                        # Mutate the comparison copy only. Never alter the database or engine rows.
                        original = expected
                        expected = {"columns": list(original["columns"]),
                                    "rows": [list(row) for row in original["rows"]]}
                        if expected["rows"]:
                            value = expected["rows"][0][0]
                            expected["rows"][0][0] = str(int(value) + 1) if str(value).isdigit() else "DRIFT"
                        else:
                            expected["columns"][0] += "_DRIFT"
                    for (engine, passes), runs in outputs.items():
                        actual = result_fields(runs[slot])
                        stats["checks"] += 1
                        case_data["checks"] += 1
                        if actual != expected:
                            stats["failed"] += 1
                            case_data["failed"] += 1
                            path = root / f"failure-{index}-{name}-{engine}-{passes}.json"
                            try:
                                location = path.relative_to(ROOT).as_posix()
                            except ValueError:
                                location = path.as_posix()
                            failure = {"format": "vec-sql/failure-v1", "environment": host,
                                       "seed": seed, "index": index, "oracle": name,
                                       "engine": engine, "passes": passes, "threads": 1,
                                       "sql": sql, "tables": dataset, "demo": inject,
                                       "expected": expected, "actual": actual,
                                       "difference": first_difference(expected, actual),
                                       "replay": f'python lab/replay.py "{location}"',
                                       "regenerate": f"python lab/run.py --oracle {name} --case {seed}:{index}"}
                            if original is not None:
                                failure["original_reference"] = original
                            path.write_text(json.dumps(failure, indent=2, ensure_ascii=False), encoding="utf-8")
                            failures.append({"path": path.relative_to(folder).as_posix(),
                                             "sql": sql, "replay": failure["replay"],
                                             "difference": failure["difference"]})
                cases.append(case_data)
    report = {"versions": versions, "seeds": seeds, "categories": categories, "cases": cases,
              "checks": sum(s["checks"] for s in categories.values()), "failed": len(failures)}
    folder.mkdir(exist_ok=True, parents=True)
    summary = {**report, "environment": host, "failures": failures, "demo": inject}
    (folder / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"差分 {len(cases)} 条 SQL，{report['checks']} 次对照，失败 {len(failures)} 次。参考库 {versions}")
    if failures:
        print("首个差异", failures[0]["sql"], "\n", failures[0]["difference"], "\n复现", failures[0]["replay"])
    return report
