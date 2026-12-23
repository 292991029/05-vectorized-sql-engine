"""Local CLI bridge. All benchmark and differential inputs are generated under target/lab."""
import csv
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "target" / "lab"
RELEASE = ROOT / "target" / "release"
SUFFIX = ".exe" if os.name == "nt" else ""
BIN = RELEASE / f"vec-sql{SUFFIX}"
GENERATOR = RELEASE / "examples" / f"bench_wide{SUFFIX}"


def configure_output():
    # Redirected Windows streams can default to the ANSI code page even in
    # UTF-8 terminals. Keep the user's explicit encoding and interactive TTY.
    if os.name == "nt" and not os.environ.get("PYTHONIOENCODING"):
        for stream in (sys.stdout, sys.stderr):
            if not stream.isatty():
                stream.reconfigure(encoding="utf-8")


def build(*, samples=True):
    command = ["cargo", "build", "--locked", "--offline", "--release", "--bin", "vec-sql"]
    if samples:
        command.extend(["--example", "bench_wide"])
    subprocess.run(command, cwd=ROOT, check=True)


def write_csv(path, names, rows):
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(names)
        writer.writerows(rows)


def run_sql(tables, statements, engine, passes, threads=1, profile=False):
    """One process per configuration. One JSON object per SELECT, even on SQL errors."""
    cmd = [str(BIN), "--profile-json" if profile else "--json",
           "--engine", engine, "--passes", passes, "--threads", str(threads)]
    for name, path in tables.items():
        cmd.extend(["--register", f"{name}={path}"])
    if any("\n" in text or "\r" in text for text in statements):
        raise ValueError("每条 SQL 必须写在同一行")
    proc = subprocess.run(cmd, input="\n".join(statements) + "\n", capture_output=True,
                          text=True, encoding="utf-8", timeout=120, cwd=ROOT)
    results = [json.loads(line) for line in proc.stdout.splitlines()]
    if len(results) != len(statements) or (proc.returncode and not any("error" in r for r in results)):
        raise RuntimeError(f"vec-sql 进程异常退出 {proc.returncode}: {proc.stderr[:1000]}")
    return results
