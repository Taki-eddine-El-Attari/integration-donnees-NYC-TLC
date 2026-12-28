"""G1: build the integrated fact tables and answer three questions with DuckDB, then with Spark, in the same container.

Both engines run the same SQL (transform.integrated_sql), with 5 GB of memory each and all processors. The raw files are first copied inside the container,
so that neither engine pays for the slow access to Windows folders. The two sets of tables are then compared row by row.
Output: results/G1_engines.csv, G1_queries.csv, G1_differences.csv.
"""

import csv
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

from audit import FILES, OUT, RAW
from benchmark import QUERIES, timed
from transform import DIMENSIONS, ENRICHED, MODEL, connect, integrated_sql

MEMORY_GB = 5
MOUNTED = Path("/data/raw")
SPARK_MODEL = MODEL.parent / "integrated_spark"


def container() -> tuple[float, float]:
    """Processor seconds used by the container so far, and peak memory of the live processes in MiB."""
    cpu = next(int(line.split()[1]) for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines() if line.startswith("usage_usec")) / 1e6
    peak = 0
    for status in Path("/proc").glob("[0-9]*/status"):
        try:
            peak += sum(int(line.split()[1]) for line in status.read_text().splitlines() if line.startswith("VmHWM"))
        except OSError:
            pass
    return cpu, peak / 1024


def run_duckdb() -> dict:
    start = time.perf_counter()
    con = connect()
    con.execute(f"SET memory_limit = '{MEMORY_GB}GB'")
    con.execute("SELECT 1").fetchall()
    result = {"start_s": time.perf_counter() - start, "build": {}}
    MODEL.mkdir(parents=True)
    for (cat, year), file in FILES.items():
        start = time.perf_counter()
        con.execute(f"""COPY (SELECT * EXCLUDE (status) FROM ({integrated_sql(cat, year, (RAW / file).as_posix())}) WHERE status IS NULL ORDER BY pickup_ts, source_row)
                        TO '{MODEL / f'fact_{cat}_{year}'}.parquet' (FORMAT parquet, COMPRESSION zstd)""")
        result["build"][f"{cat} {year}"] = time.perf_counter() - start
    for name, sql in DIMENSIONS.items():
        con.execute(f"COPY ({sql.format(raw=RAW.as_posix())}) TO '{MODEL / name}.parquet' (FORMAT parquet)")
        con.execute(f"CREATE VIEW {name} AS FROM read_parquet('{MODEL / name}.parquet')")
    con.execute(f"CREATE VIEW fact AS FROM read_parquet('{MODEL}/fact_*.parquet')")
    con.execute(ENRICHED.format(fact="fact"))
    result["queries"] = {name: timed(con, sql, 3) for name, sql in QUERIES.items()}
    return result


def spark_sql(sql: str) -> str:
    """The four differences of dialect. 3600.0 is a decimal in Spark, and dividing by it rounds to 6 decimals."""
    return sql.replace("epoch(dropoff - pickup)", "timestampdiff(SECOND, pickup, dropoff)").replace("::VARCHAR", "::STRING").replace("3600.0", "3600.0D").replace("CREATE OR REPLACE VIEW", "CREATE OR REPLACE TEMP VIEW")


def run_spark() -> dict:
    from pyspark.sql import SparkSession

    start = time.perf_counter()
    spark = (SparkSession.builder.master("local[*]").config("spark.driver.memory", f"{MEMORY_GB}g").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_NTZ").config("spark.sql.ansi.enabled", "true").config("spark.sql.ansi.doubleQuotedIdentifiers", "true")
             .config("spark.sql.parquet.compression.codec", "zstd").config("spark.local.dir", str(MODEL.parent / "tmp_spark")).config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("SELECT 1").collect()
    result = {"start_s": time.perf_counter() - start, "build": {}}
    for (cat, year), file in FILES.items():
        start = time.perf_counter()
        path = (RAW / file).as_posix()
        spark.read.parquet(path).selectExpr("*", "_metadata.row_index AS file_row_number").createOrReplaceTempView("raw")
        sql = spark_sql(integrated_sql(cat, year, path)).replace(f"read_parquet('{path}', file_row_number = true)", "raw")
        spark.sql(sql).where("status IS NULL").drop("status").orderBy("pickup_ts", "source_row").write.parquet(str(SPARK_MODEL / f"fact_{cat}_{year}"))
        result["build"][f"{cat} {year}"] = time.perf_counter() - start
    for name in DIMENSIONS:
        spark.read.parquet(f"{MODEL / name}.parquet").createOrReplaceTempView(name)
    spark.read.parquet(*(str(SPARK_MODEL / f"fact_{c}_{y}") for c, y in FILES)).createOrReplaceTempView("fact")
    spark.sql(spark_sql(ENRICHED.format(fact="fact")))
    result["queries"] = {}
    for name, sql in QUERIES.items():
        durations = []
        for _ in range(3):
            start = time.perf_counter()
            rows = [tuple(r) for r in spark.sql(sql).collect()]
            durations.append(time.perf_counter() - start)
        result["queries"][name] = (sorted(durations)[1], rows)
    return result


def write(name: str, header: list, rows: list) -> None:
    with (OUT / f"{name}.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    print(f"\n== {name}\n{' | '.join(header)}")
    for row in rows:
        print(" | ".join(map(str, row)), flush=True)


def differences() -> None:
    """Rows present on one side only, then rows whose value differs, column by column."""
    con = connect()
    con.execute(f"SET memory_limit = '{MEMORY_GB}GB'")
    rows = []
    for cat, year in FILES:
        a, b = f"read_parquet('{MODEL}/fact_{cat}_{year}.parquet')", f"read_parquet('{SPARK_MODEL}/fact_{cat}_{year}/*.parquet')"
        columns = [r[0] for r in con.execute(f"DESCRIBE FROM {a}").fetchall() if r[0] not in ("source_file", "source_row")]
        found = con.execute(f"""SELECT count(*), count(*) FILTER (a.source_row IS NULL OR b.source_row IS NULL),
            {', '.join(f'count(*) FILTER (a.source_row = b.source_row AND a."{c}" IS DISTINCT FROM b."{c}")' for c in columns)}
            FROM {a} a FULL JOIN {b} b USING (source_row)""").fetchone()
        rows.append([cat, year, found[0], found[1], sum(found[2:]), " ".join(f"{c}={n}" for c, n in zip(columns, found[2:]) if n)])
    write("G1_differences", ["category", "year", "rows", "rows_on_one_side", "different_values", "columns"], rows)


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    for file in MOUNTED.iterdir():
        shutil.copy(file, RAW)
    measured = {}
    for engine in ("duckdb", "spark"):
        before = container()[0]
        out = subprocess.run([sys.executable, __file__, engine], stdout=subprocess.PIPE, text=True, check=True).stdout
        measured[engine] = json.loads(out.splitlines()[-1]) | {"cpu_s": container()[0] - before}
    size = lambda folder: sum(f.stat().st_size for f in folder.rglob("*.parquet") if "fact" in str(f)) / 2**20  # noqa: E731
    write("G1_engines", ["engine", "start_s", *(f"build_{c}_{y}_s" for c, y in FILES), "build_total_s", "cpu_s", "peak_memory_mib", "fact_tables_mib"],
          [[e, round(m["start_s"], 2), *(round(s, 1) for s in m["build"].values()), round(sum(m["build"].values()), 1), round(m["cpu_s"]), round(m["peak_mib"]), round(size(MODEL if e == "duckdb" else SPARK_MODEL))] for e, m in measured.items()])
    d, s = measured["duckdb"]["queries"], measured["spark"]["queries"]
    write("G1_queries", ["query", "duckdb_s", "spark_s", "same_result"], [[q, round(d[q][0], 2), round(s[q][0], 2), d[q][1] == s[q][1]] for q in QUERIES])
    differences()


if __name__ == "__main__":
    if len(sys.argv) == 1:
        main()
    else:
        measures = {"duckdb": run_duckdb, "spark": run_spark}[sys.argv[1]]()
        print(json.dumps(measures | {"peak_mib": container()[1]}, default=str))
