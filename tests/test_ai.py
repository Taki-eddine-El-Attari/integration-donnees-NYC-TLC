"""Imputation on made-up trips with a known answer. Run: python tests/test_ai.py"""

import sys
from pathlib import Path

import duckdb
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from ai_impute import fit, load, metrics, table  # noqa: E402

# 3,000 trips at 10 mph: a duration is 360 s per mile, minus 5 %, exact or plus 5 % in equal shares. Trips 0 to 9 have no duration, trips 10 to 19 no distance.
# Operator 2 is twice slower. Zone 99 has too few trips to give a usual duration.
TRIPS = """
    SELECT 'f' source_file, i source_row, CASE WHEN i % 3 = 0 THEN '2' ELSE '1' END operator_id, TIMESTAMP '2025-03-03 08:00' + INTERVAL (i % 60) MINUTE pickup_ts, 8 pickup_hour,
           1 pickup_zone_id, CASE WHEN i % 300 = 1 THEN 99 ELSE 1 + i % 10 END dropoff_zone_id, 1 payment_type, CASE WHEN i NOT BETWEEN 10 AND 19 THEN 1.0 + i % 10 END miles,
           CASE WHEN i >= 10 THEN 360 * (1 + i % 10) * CASE WHEN i % 3 = 0 THEN 2 ELSE 1 END * (0.95 + 0.05 * (i // 30 % 3)) END duration_s, 3.0 + 2 * (i % 10) fare_usd, 5.0 + 2 * (i % 10) amount_ex_tip_usd
    FROM range(3000) r(i)"""
SMALL = {"train_rows": 2000, "max_iter": 150}

con = duckdb.connect()
con.execute(f"CREATE TABLE trips AS {TRIPS}")
load(con, "trips", test_rows=500)
assert con.execute("SELECT count(*), count(*) FILTER (is_test), count(*) FILTER (duration_s IS NULL AND is_test) FROM t").fetchone() == (2990, 500, 0)

# Without operator 2, the zones, the distance and the model all give 360 s per mile, except the zones for the rare zone.
model = fit(con, "operator_id = '1'", **SMALL)
x, truth, simple = table(con, "(FROM t WHERE is_test AND operator_id = '1' AND dz <> 99)")
assert len(truth) == con.execute("SELECT count(*) FROM t WHERE is_test AND operator_id = '1' AND dz <> 99").fetchone()[0] > 100
center = 360 * x[:, 0]
assert np.allclose(truth, center, rtol=0.0501) and not np.allclose(truth, center)
assert np.allclose(simple["median between the two zones"], center) and np.allclose(simple["distance / median speed of the hour"], center)
assert np.allclose(np.exp(model.predict(x)), center, rtol=0.01)
rare = table(con, "(FROM t WHERE dz = 99)")[2]
assert (rare["median between the two zones"] == rare["median of the file"]).all()
assert con.execute("SELECT count(*) FROM known WHERE operator_id = '2' OR is_test").fetchone()[0] == 0

# Changing the hidden durations changes neither the reference medians nor the model.
model = fit(con, **SMALL)
before = [model.predict(table(con, "t")[0]), *table(con, "t")[2].values()]
con.execute("UPDATE t SET duration_s = duration_s * 50 WHERE is_test")
model = fit(con, **SMALL)
after = [model.predict(table(con, "t")[0]), *table(con, "t")[2].values()]
assert all((a == b).all() for a, b in zip(before, after))

# Errors of +1 and -10 minutes, the first one within 20 % of the truth.
assert metrics(np.array([600.0, 1200.0]), np.array([660.0, 600.0])) == [5.5, 5.5, -4.5, 50.0]
print("Test set hidden, simple estimates, model and metrics as expected")
