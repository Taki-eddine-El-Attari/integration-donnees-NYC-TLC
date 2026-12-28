"""Quality metrics on hand-made rows, before and after the real transformation. Run: python tests/test_quality.py"""

import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from quality import quality_sql  # noqa: E402
from transform import integrated_sql  # noqa: E402

# vendor, payment, pickup, dropoff, from, to, miles, fare, extra, mta, tip, tolls, improvement, congestion, airport, cbd, total
ROWS = [
    "2, 1, '2025-03-05 10:00', '2025-03-05 10:20', 100, 200, 3.0, 15.0, 1.0, 0.5, 4.0, 0.0, 1.0, 2.5, 0.0, 0.75, 24.75",   # sound
    "1, 1, '2025-03-05 10:00', '2025-03-05 10:20', 100, 200, 3.0, 15.0, 3.25, 0.5, 4.0, 0.0, 1.0, 2.5, 0.0, 0.75, 23.75",  # surcharges inside extra: coherent
    "2, 0, '2025-03-05 11:00', '2025-03-05 11:20', 100, 200, 3.0, 15.0, 0.0, 0.5, 0.0, 0.0, 1.0, NULL, NULL, 0.75, 19.75", # flex, NULL surcharge charged: coherent
    "2, 1, '2025-03-05 12:00', '2025-03-05 12:20', 100, 200, 3.0, 15.0, 1.0, 0.5, 4.0, 0.0, 1.0, 2.5, 0.0, 0.75, 99.0",    # unexplained total
    "2, 4, '2025-03-05 13:00', '2025-03-05 13:20', 100, 200, 3.0, 15.0, 1.0, 0.5, 0.0, 0.0, 1.0, 2.5, 0.0, 0.75, 20.75",   # cancelled trip
    "2, 4, '2025-03-05 13:00', '2025-03-05 13:20', 100, 200, 3.0, -15.0, -1.0, -0.5, 0.0, 0.0, -1.0, -2.5, 0.0, -0.75, -20.75",  # its reversal
    "2, 1, '2025-03-09 01:50', '2025-03-09 03:10', 100, 200, 3.0, 15.0, 1.0, 0.5, 4.0, 0.0, 1.0, 2.5, 0.0, 0.75, 24.75",   # clock change
    "2, 1, '2025-03-05 14:00', '2025-03-05 14:20', 100, 999, 0.0, 15.0, 1.0, 0.5, 4.0, 0.0, 1.0, 2.5, 0.0, 0.75, 24.75",   # no distance, zone not in the table
]
COLS = ("VendorID, payment_type, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance, fare_amount, extra, mta_tax, "
        "tip_amount, tolls_amount, improvement_surcharge, congestion_surcharge, airport_fee, cbd_congestion_fee, total_amount")
EXPECTED = dict(n0=8, n1=7, unique0=7, unique1=7, complete0=8, complete1=5, valid0=5, valid1=7, price0=6, price1=5, price_n1=6, fk0=7, fk1=6, usable0=5, usable1=5)

path = Path(tempfile.gettempdir()) / "tlc_quality.parquet"
con = duckdb.connect()
con.execute("CREATE TABLE dim_zone AS SELECT unnest(range(1, 266)) zone_id")
con.execute(f"""COPY (SELECT * REPLACE (tpep_pickup_datetime::TIMESTAMP AS tpep_pickup_datetime, tpep_dropoff_datetime::TIMESTAMP AS tpep_dropoff_datetime)
                FROM (VALUES {', '.join(f'({r})' for r in ROWS)}) t({COLS})) TO '{path.as_posix()}' (FORMAT parquet)""")
con.execute(f"CREATE TABLE fact AS SELECT * EXCLUDE (status) FROM ({integrated_sql('yellow', 2025, path.as_posix())}) WHERE status IS NULL")
cursor = con.execute(quality_sql("yellow", 2025, f"read_parquet('{path.as_posix()}', file_row_number = true)", "fact"))
got = dict(zip([d[0] for d in cursor.description], cursor.fetchone()))
path.unlink()
assert got == EXPECTED, {k: (got[k], v) for k, v in EXPECTED.items() if got[k] != v}
print(f"{len(ROWS)} rows, {len(EXPECTED)} quality counts as expected")
