"""Rules R1 to R14 on hand-made rows. Run: python tests/test_rules.py"""

import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from transform import RULES, integrated_sql  # noqa: E402

Y_COLS = "VendorID, payment_type, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance, fare_amount, tip_amount, total_amount"
H_COLS = ("hvfhs_license_num, pickup_datetime, dropoff_datetime, trip_time, PULocationID, DOLocationID, trip_miles, base_passenger_fare, "
          "tips, tolls, bcf, sales_tax, congestion_surcharge, airport_fee, cbd_congestion_fee")
# name: (row, expected status, expected rules)
YELLOW = {
    "normal": ("2, 1, '2025-03-05 10:00', '2025-03-05 10:20', 100, 200, 3.0, 15.0, 4.0, 24.0", None, ""),
    "reversal": ("2, 4, '2025-03-05 11:00', '2025-03-05 11:20', 100, 200, 3.0, -15.0, 0.0, -20.0", "R1", None),
    "reversed trip": ("2, 4, '2025-03-05 11:00', '2025-03-05 11:20', 100, 200, 3.0, 15.0, 0.0, 20.0", None, "R11,R14"),
    "rebilled: reversal": ("2, 2, '2025-03-05 12:00', '2025-03-05 12:20', 100, 200, 3.0, -15.0, 0.0, -20.0", "R1", None),
    "rebilled: original": ("2, 2, '2025-03-05 12:00', '2025-03-05 12:20', 100, 200, 3.0, 15.0, 0.0, 20.0", "R2", None),
    "rebilled: final": ("2, 2, '2025-03-05 12:00', '2025-03-05 12:25', 100, 201, 3.5, 17.0, 0.0, 22.0", None, "R14"),
    "copy 1": ("1, 1, '2025-03-05 13:00', '2025-03-05 13:20', 100, 200, 3.0, 15.0, 4.0, 24.0", None, ""),
    "copy 2": ("1, 1, '2025-03-05 13:00', '2025-03-05 13:20', 100, 200, 3.0, 15.0, 4.0, 24.0", "R3", None),
    "lone negative": ("2, 4, '2025-03-05 14:00', '2025-03-05 14:20', 100, 200, 3.0, -15.0, 0.0, -20.0", "R4", None),
    "wrong month": ("2, 1, '2009-01-01 00:10', '2009-01-01 00:20', 100, 200, 3.0, 15.0, 4.0, 24.0", "R5", None),
    "clock change": ("2, 1, '2025-03-09 01:50', '2025-03-09 03:10', 100, 200, 3.0, 15.0, 4.0, 24.0", None, "R6"),
    "helix": ("7, 1, '2025-03-05 15:00', '2025-03-05 15:00', 100, 200, 3.0, 15.0, 4.0, 24.0", None, "R8"),
    "no distance": ("2, 1, '2025-03-05 16:00', '2025-03-05 16:20', 100, 200, 0.0, 15.0, 4.0, 24.0", None, "R9"),
    "too fast": ("2, 1, '2025-03-05 17:00', '2025-03-05 17:20', 100, 200, 9000.0, 15.0, 4.0, 24.0", None, "R10"),
    "flex fare": ("2, 0, '2025-03-05 18:00', '2025-03-05 18:20', 264, 265, 3.0, -4.75, 0.0, 1.0", None, "R13,R14"),
}
HVFHV = {
    "normal": ("'HV0003', '2025-03-05 10:00', '2025-03-05 10:20', 1200, 100, 265, 3.0, 20.0, 2.0, 1.0, 0.5, 1.8, 2.75, 0.0, 1.5", None, ""),
    "clock change": ("'HV0003', '2025-03-09 01:50', '2025-03-09 03:10', 1200, 100, 200, 3.0, 20.0, 0, 0, 0, 0, 0, 0, 0", None, "R6"),
    "missing hour": ("'HV0003', '2025-03-09 02:55', '2025-03-09 03:20', 1500, 100, 200, 3.0, 20.0, 0, 0, 0, 0, 0, 0, 0", None, "R7"),
    "fare offset by taxes": ("'HV0003', '2025-03-05 11:00', '2025-03-05 11:20', 1200, 100, 200, 3.0, -1.1, 0, 0, 0.3, 0.8, 0, 0, 0", None, "R12,R13"),
}


def run(con, cat: str, cols: str, cases: dict) -> dict:
    path = Path(tempfile.gettempdir()) / f"tlc_rules_{cat}.parquet"
    time_cols = [c.strip() for c in cols.split(",") if "datetime" in c]
    con.execute(f"""COPY (SELECT * REPLACE ({', '.join(f'{c}::TIMESTAMP AS {c}' for c in time_cols)})
                    FROM (VALUES {', '.join(f'({row})' for row, *_ in cases.values())}) t({cols})) TO '{path.as_posix()}' (FORMAT parquet)""")
    cursor = con.execute(f"FROM ({integrated_sql(cat, 2025, path.as_posix())}) ORDER BY source_row")
    names = [d[0] for d in cursor.description]
    rows = dict(zip(cases, (dict(zip(names, r)) for r in cursor.fetchall()), strict=True))
    path.unlink()
    for name, (_, status, rules) in cases.items():
        got = rows[name]
        assert got["status"] == status, f"{cat} / {name}: status {got['status']}, expected {status}"
        assert rules is None or got["rules"] == rules, f"{cat} / {name}: rules {got['rules']!r}, expected {rules!r}"
    return rows


con = duckdb.connect()
y, h = run(con, "yellow", Y_COLS, YELLOW), run(con, "fhvhv", H_COLS, HVFHV)
assert y["normal"]["amount_ex_tip_usd"] == 20.0 and y["normal"]["tip_usd"] == 4.0
assert y["reversed trip"]["amount_ex_tip_usd"] is None and y["reversed trip"]["miles"] == 3.0
assert y["clock change"]["duration_s"] == 20 * 60
assert y["helix"]["duration_s"] is None and y["helix"]["miles"] == 3.0
assert y["too fast"]["miles"] is None and y["too fast"]["duration_s"] is None
assert y["flex fare"]["fare_usd"] is None and y["flex fare"]["amount_ex_tip_usd"] == 1.0 and y["flex fare"]["tip_usd"] is None
assert y["flex fare"]["geo_confidence"] == "low" and h["normal"]["geo_confidence"] == "medium"
assert abs(float(h["normal"]["amount_ex_tip_usd"]) - 27.55) < 1e-9
assert h["clock change"]["duration_s"] == 1200
assert h["missing hour"]["pickup_hour"] == 1 and h["missing hour"]["duration_s"] == 1500
covered = {s for _, s, _ in (*YELLOW.values(), *HVFHV.values()) if s} | {r for _, _, rs in (*YELLOW.values(), *HVFHV.values()) for r in (rs or "").split(",") if r}
assert covered == set(RULES), f"rules without a test: {set(RULES) - covered}"
print(f"{len(YELLOW) + len(HVFHV)} cases passed, {len(covered)} rules covered")
