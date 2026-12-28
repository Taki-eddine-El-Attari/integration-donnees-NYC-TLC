"""D1: same three questions on the stored model and on virtual views that transform the raw files at each query.

Timings depend on the machine. The two results must be identical, otherwise the script stops.
"""

import time

from audit import FILES, RAW, save
from transform import ENRICHED, MODEL, connect, integrated_sql, open_model

QUERIES = {
    "Q1 trips per weekday": 'SELECT category, "year", iso_weekday, count(*) FROM trips GROUP BY ALL ORDER BY ALL',
    "Q4 median speed in Manhattan": """SELECT "year", category, pickup_hour, round(median(speed_mph), 3) FROM trips
        WHERE pickup_borough = 'Manhattan' AND dropoff_borough = 'Manhattan' GROUP BY ALL ORDER BY ALL""",
    "Q5 median amount per mile": 'SELECT category, "year", round(median(amount_per_mile), 3) FROM trips GROUP BY ALL ORDER BY ALL',
}


def timed(con, sql: str, runs: int) -> tuple[float, list]:
    durations = []
    for _ in range(runs):
        start = time.perf_counter()
        rows = con.execute(sql).fetchall()
        durations.append(time.perf_counter() - start)
    return sorted(durations)[runs // 2], rows


def main() -> None:
    con = connect()
    open_model(con)
    stored = {name: timed(con, sql, 3) for name, sql in QUERIES.items()}
    union = " UNION ALL ".join(f"(SELECT * EXCLUDE (status) FROM ({integrated_sql(c, y, (RAW / f).as_posix())}) WHERE status IS NULL)"
                               for (c, y), f in FILES.items())
    con.execute(f"CREATE VIEW virtual_fact AS {union}")
    con.execute(ENRICHED.format(fact="virtual_fact"))
    con.execute("CREATE TEMP TABLE bench (query VARCHAR, stored_s DOUBLE, virtual_s DOUBLE)")
    for name, sql in QUERIES.items():
        seconds, rows = timed(con, sql, 1)
        if rows != stored[name][1]:
            raise RuntimeError(f"{name}: stored and virtual results differ")
        con.execute("INSERT INTO bench VALUES (?, ?, ?)", (name, stored[name][0], seconds))
    save(con, "D1_stored_vs_virtual", "SELECT query, round(stored_s, 2) stored_s, round(virtual_s, 2) virtual_s, round(virtual_s / stored_s) AS ratio FROM bench")
    size = lambda files: sum(f.stat().st_size for f in files) / 2**20  # noqa: E731
    print(f"\nRaw files: {size(RAW.glob('*.parquet')):.0f} MiB, integrated model: {size(MODEL.glob('*.parquet')):.0f} MiB")


if __name__ == "__main__":
    main()
