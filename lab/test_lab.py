import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from differential import KINDS, query, verify
from run import EXAMPLES, options, write_report


class LabTests(unittest.TestCase):
    def test_matrix(self):
        self.assertEqual([len(list(options(ex))) for ex in EXAMPLES], [12, 16, 16])
        for ex in EXAMPLES:
            keys = [(family, mask) for family, mask, _ in options(ex)]
            self.assertEqual(len(set(keys)), len(keys))
            self.assertIn(("row", 0), keys)

    def test_offline_json_payload_cannot_close_script(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "report.html"
            data = {"sql": "</script><script>throw 1</script>"}
            write_report(data, path)
            html = path.read_text(encoding="utf-8")
            self.assertNotIn(data["sql"], html)
            payload = html.split('id="data" type="application/json">')[1].split("</script>")[0]
            self.assertEqual(json.loads(payload), data)
            self.assertIn("connect-src 'none'", html)

    def test_sqlite_diff_runs_real_engine(self):
        with tempfile.TemporaryDirectory() as tmp, patch("builtins.print"):
            report = verify([31], 8, "sqlite", folder=tmp)
            self.assertEqual(report["checks"], 32)
            self.assertEqual(report["failed"], 0)
            self.assertEqual(len(report["categories"]), len(KINDS))

    def test_injected_mismatch_creates_reproducible_case(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch("differential.run_sql", return_value=[{"rows": [["wrong"]]}]), patch("builtins.print"):
                report = verify([31], 1, "sqlite", case=4, folder=tmp)
            self.assertEqual(report["failed"], 4)
            path = Path(tmp) / "31" / "failure-4-sqlite-row-none.json"
            problem = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(problem["sql"], query(31, 4)[1])
            self.assertIn("--case 31:4", problem["regenerate"])
            self.assertIn("lab/replay.py", problem["replay"])
            self.assertNotEqual(problem["expected"], problem["actual"])
            self.assertTrue(path.with_name("sales.csv").exists())
            with patch("builtins.print"):
                replay = verify([31], 1, "sqlite", case=4, folder=tmp)
            self.assertEqual(replay["failed"], 0)

    def test_single_file_replay_and_fresh_oracle(self):
        with tempfile.TemporaryDirectory() as isolated:
            record = Path(isolated) / "moved case.json"
            with tempfile.TemporaryDirectory() as tmp:
                with patch("builtins.print"):
                    report = verify([31], 1, "sqlite", case=7, folder=tmp, inject=True)
                self.assertEqual(report["failed"], 4)
                source = Path(tmp) / "31" / "failure-7-sqlite-vectorized-all.json"
                record.write_bytes(source.read_bytes())
                summary = json.loads((Path(tmp) / "summary.json").read_text(encoding="utf-8"))
                self.assertEqual(len(summary["failures"]), 4)
            # The original CSV, SQL, summary and other configurations have all been removed.
            problem = json.loads(record.read_text(encoding="utf-8"))
            self.assertTrue(problem["demo"])
            self.assertEqual(problem["original_reference"], problem["actual"])
            self.assertIn("sqlite", problem["environment"]["oracles"])
            self.assertEqual(problem["difference"], {"field": "rows[0][0]", "column": "cnt",
                                                      "expected": "1", "actual": "0"})
            for flags, code in [([], 1), (["--fresh-oracle"], 0)]:
                with self.subTest(flags=flags):
                    cmd = [sys.executable, str(Path(__file__).with_name("replay.py").resolve()),
                           str(record), "--skip-build", *flags]
                    result = subprocess.run(cmd, capture_output=True, encoding="utf-8", cwd=isolated,
                                            env={**os.environ, "PYTHONUTF8": "0" if os.name == "nt" else "1",
                                                 "PYTHONIOENCODING": ""}, timeout=30)
                    self.assertEqual(result.returncode, code, result.stderr)
                    self.assertIn("使用保存的参考值" if code else "重新计算参考值", result.stdout)
                    comparison = json.loads(result.stdout.splitlines()[-1])
                    self.assertTrue(comparison["actual_reproduced"])
                    self.assertEqual(comparison["matches"], code == 0)
                    self.assertEqual(comparison["difference"], problem["difference"] if code else None)

    def test_demo_requires_one_explicit_sqlite_case(self):
        for mode, case in [("sqlite", None), ("auto", 7), ("both", 7), ("duckdb", 7)]:
            with self.subTest(mode=mode, case=case), self.assertRaises(ValueError):
                verify([31], 1, mode, case=case, inject=True)

    def test_replay_accepts_with_cte(self):
        from replay import load_record
        from differential import SCHEMAS
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "cte.json"
            record = {
                "format": "vec-sql/failure-v1",
                "engine": "vectorized",
                "passes": "all",
                "threads": 1,
                "oracle": "sqlite",
                "tables": {k: [v, []] for k, v in SCHEMAS.items()},
                "sql": "WITH cte AS (SELECT 1 AS x) SELECT x FROM cte",
            }
            p.write_text(json.dumps(record), encoding="utf-8")
            loaded = load_record(p)
            self.assertEqual(loaded["sql"], record["sql"])


if __name__ == "__main__":
    unittest.main()
