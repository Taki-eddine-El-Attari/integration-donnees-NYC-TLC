"""E1: run the whole pipeline, twice by default, and compare every output of the two runs byte by byte.

Usage: python src/run.py [number of runs]
Each run starts by deleting the previous outputs, so a file left over from an older run cannot pass the comparison.
Stops at the first failing step. Writes results/E1_steps.csv, results/E1_comparison.csv and results/E1_journal.txt.
"""

import csv
import hashlib
import os
import platform
import subprocess
import sys
import time

import duckdb

from audit import OUT, ROOT
from transform import MODEL

STEPS = ["src/download.py", "tests/test_rules.py", "tests/test_quality.py", "tests/test_ai.py", "tests/test_discussion.py", "src/audit.py", "src/transform.py",
         "src/quality.py", "src/questions.py", "src/official.py", "src/ai_impute.py", "src/discussion.py"]
# Not compared and never deleted: durations.
KEPT = ("D1_", "E1_", "G1_")


def outputs() -> list:
    return sorted([*MODEL.glob("*.parquet"), *(f for f in OUT.glob("*.csv") if not f.name.startswith(KEPT))])


def fingerprints() -> dict:
    found = {}
    for path in outputs():
        with path.open("rb") as f:
            found[path.relative_to(ROOT).as_posix()] = (path.stat().st_size, hashlib.file_digest(f, "sha256").hexdigest())
    return found


def write(name: str, header: list, rows: list) -> None:
    with (OUT / name).open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def main() -> None:
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    if runs < 1:
        sys.exit("The number of runs must be at least 1")
    OUT.mkdir(exist_ok=True)
    timings, found = [], []
    with (OUT / "E1_journal.txt").open("w", encoding="utf-8") as journal:
        journal.write(f"Python {platform.python_version()}, DuckDB {duckdb.__version__}, {platform.system()} {platform.release()}, {os.cpu_count()} threads\n")
        for run in range(1, runs + 1):
            for old in outputs():
                old.unlink()
            for step in STEPS:
                start = time.perf_counter()
                result = subprocess.run([sys.executable, str(ROOT / step)], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, encoding="utf-8", errors="replace", env={**os.environ, "PYTHONIOENCODING": "utf-8"})
                seconds = time.perf_counter() - start
                journal.write(f"\n##### Run {run}, {step}: exit code {result.returncode}, {seconds:.1f} s\n{result.stdout}")
                journal.flush()
                if result.returncode:
                    sys.exit(f"Run {run} stopped at {step}\n{result.stdout}")
                timings.append((run, step, round(seconds, 1)))
                print(f"Run {run}  {step:<24} {seconds:6.1f} s", flush=True)
            found.append(fingerprints())
            print(f"Run {run}  total {sum(s for r, _, s in timings if r == run):.0f} s, {len(found[-1])} files", flush=True)
    write("E1_steps.csv", ["run", "step", "seconds"], timings)
    if runs == 1:
        return
    names = sorted(set().union(*found))
    rows = [(n, found[0].get(n, ("", ""))[0], found[0].get(n, ("", "missing"))[1], len({f.get(n) for f in found}) == 1) for n in names]
    write("E1_comparison.csv", ["file", "bytes", "sha256_run_1", "identical_in_all_runs"], rows)
    different = [r[0] for r in rows if not r[3]]
    if different:
        sys.exit(f"{len(different)} of {len(names)} files differ between runs: {', '.join(different)}")
    print(f"{len(names)} files identical in {runs} runs")


if __name__ == "__main__":
    main()
