"""Section B audit on the complete source files. Writes one CSV per question in results/.

Every figure comes from the full Parquet files, no sampling. Only exact aggregates are used
(no approx_*), and averages are rounded, so two runs give identical files.
"""

import json
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
OUT = ROOT / "results"
FILES = {(c, y): f"{c}_tripdata_{y}-03.parquet" for c in ("yellow", "fhvhv") for y in (2022, 2025)}

# Thresholds (B4), justified in section B4 of the report
MAX_SPEED_MPH = 80
MAX_DURATION_S = 6 * 3600
PLAUSIBLE = f"dur > 0 AND miles / (dur / 3600.0) <= {MAX_SPEED_MPH}"

# One row per source row, with the common columns needed by B3 to B8. No cleaning here.
# amount_ex_tip: everything charged except tips, the only amount both sources can express.
# Rounded to cents: otherwise floating point residues turn exact zeros into tiny negative amounts.
STAGING = """
CREATE TEMP TABLE trips AS
SELECT 'Yellow' category, {y} "year", VendorID::VARCHAR operator, payment_type,
       tpep_pickup_datetime pickup, tpep_dropoff_datetime dropoff, NULL::BIGINT trip_time,
       PULocationID::INT pu, DOLocationID::INT "do", trip_distance miles,
       fare_amount fare, round(total_amount - tip_amount, 2) amount_ex_tip, airport_fee
FROM '{raw}/yellow_tripdata_{y}-03.parquet'
UNION ALL
SELECT 'HVFHV', {y}, hvfhs_license_num, NULL, pickup_datetime, dropoff_datetime, trip_time,
       PULocationID::INT, DOLocationID::INT, trip_miles, base_passenger_fare,
       round(base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge + airport_fee {cbd}, 2), airport_fee
FROM '{raw}/fhvhv_tripdata_{y}-03.parquet'
"""

# Reason -> SQL condition (B4). dur = seconds between the two timestamps.
ANOMALIES = {
    "duration_zero": "dur = 0",
    "duration_negative": "dur < 0",
    "duration_over_6h": f"dur > {MAX_DURATION_S}",
    "distance_zero_fare_positive": "miles = 0 AND fare > 0",
    f"speed_over_{MAX_SPEED_MPH}mph": f"dur > 0 AND miles / (dur / 3600.0) > {MAX_SPEED_MPH}",
    "pickup_outside_file_month": "year(pickup) <> \"year\" OR month(pickup) <> 3",
    "amount_negative": "amount_ex_tip < 0",
    "fare_negative_amount_positive": "fare < 0 AND amount_ex_tip >= 0",
}
# Trips that start before and end after the clock change (02:00 becomes 03:00), without the ~24 h meter errors.
DST = f"dur <= {MAX_DURATION_S + 3600} AND ((\"year\" = 2022 AND pickup < '2022-03-13 02:00' AND dropoff >= '2022-03-13 03:00' AND pickup >= '2022-03-12') " \
      "OR (\"year\" = 2025 AND pickup < '2025-03-09 02:00' AND dropoff >= '2025-03-09 03:00' AND pickup >= '2025-03-08'))"
TRIP_KEY = 'category, "year", operator, pickup, dropoff, pu, "do"'


def save(con, name: str, sql: str) -> None:
    con.execute(f"COPY ({sql}) TO '{(OUT / name).as_posix()}.csv' (HEADER, DELIMITER ',')")
    print(f"\n== {name}")
    cursor = con.execute(f"FROM read_csv('{(OUT / name).as_posix()}.csv', all_varchar = true)")
    print(" | ".join(d[0] for d in cursor.description))
    for row in cursor.fetchall():
        print(" | ".join("" if v is None else v for v in row))


def b1_b2_schema_and_nulls(con) -> None:
    """B1: column types side by side. B2: missing % per column, plus missing values hidden behind a code."""
    con.execute("CREATE TEMP TABLE cols (category VARCHAR, y INT, name VARCHAR, type VARCHAR, n BIGINT, missing BIGINT)")
    for (cat, y), file in FILES.items():
        src = f"'{(RAW / file).as_posix()}'"
        schema = con.execute(f"DESCRIBE FROM {src}").fetchall()
        counts = con.execute(f"SELECT count(*), {', '.join(f'count({c[0]})' for c in schema)} FROM {src}").fetchone()
        con.executemany("INSERT INTO cols VALUES (?, ?, ?, ?, ?, ?)",
                        [({'yellow': 'Yellow', 'fhvhv': 'HVFHV'}[cat], y, c[0], c[1], counts[0], counts[0] - k) for c, k in zip(schema, counts[1:])])
    save(con, "B1_schemas", """
        SELECT category, lower(name) AS "column", max(name) FILTER (y = 2022) name_2022, max(name) FILTER (y = 2025) name_2025,
               max(type) FILTER (y = 2022) type_2022, max(type) FILTER (y = 2025) type_2025,
               CASE WHEN count(*) = 1 THEN 'added or removed' WHEN count(DISTINCT name) > 1 THEN 'case changed'
                    WHEN count(DISTINCT type) > 1 THEN 'type changed' ELSE 'same' END status
        FROM cols GROUP BY ALL ORDER BY category DESC, status, "column" """)
    save(con, "B2_missing", """
        SELECT category, lower(name) AS "column", max(missing) FILTER (y = 2022) missing_2022,
               round(100.0 * max(missing / n) FILTER (y = 2022), 2) pct_2022, max(missing) FILTER (y = 2025) missing_2025,
               round(100.0 * max(missing / n) FILTER (y = 2025), 2) pct_2025
        FROM cols GROUP BY ALL ORDER BY category DESC, pct_2025 DESC, "column" """)
    y = " UNION ALL ".join(f"""
        SELECT {y} "year", count(*) n, count(*) FILTER (payment_type = 0) flex,
               count(*) FILTER (passenger_count IS NULL) pax_null,
               count(*) FILTER (passenger_count IS NULL AND payment_type = 0) pax_null_flex,
               count(*) FILTER (passenger_count = 0) pax0, count(*) FILTER (RatecodeID = 99) rate99
        FROM '{(RAW / FILES['yellow', y]).as_posix()}'""" for y in (2022, 2025))
    save(con, "B2_yellow_hidden_missing", f"""
        SELECT "year", n AS "rows", flex AS payment_type_0, pax_null AS passenger_count_null,
               pax_null_flex AS of_which_payment_type_0, pax0 AS passenger_count_0, rate99 AS ratecode_99 FROM ({y}) ORDER BY 1""")
    h = " UNION ALL ".join(f"""
        SELECT {y} "year", hvfhs_license_num license, count(*) AS "rows",
               count(*) FILTER (trim(access_a_ride_flag) = '') access_a_ride_blank,
               count(*) FILTER (on_scene_datetime IS NULL) on_scene_null,
               count(*) FILTER (originating_base_num IS NULL) originating_base_null
        FROM '{(RAW / FILES['fhvhv', y]).as_posix()}' GROUP BY ALL""" for y in (2022, 2025))
    save(con, "B2_hvfhv_hidden_missing", f"FROM ({h}) ORDER BY 1, 2")


def b1_codes_and_totals(con) -> None:
    """B1, meaning of the fields: payment codes, and whether total_amount is the sum of its components."""
    y = " UNION ALL ".join(f"""
        SELECT {y} "year", VendorID vendor, payment_type, total_amount total, fare_amount + extra + mta_tax + tip_amount + tolls_amount
               + improvement_surcharge + coalesce(congestion_surcharge, 0) + coalesce(airport_fee, 0) {cbd} parts
        FROM '{(RAW / FILES['yellow', y]).as_posix()}'""" for y, cbd in ((2022, ""), (2025, "+ cbd_congestion_fee")))
    con.execute(f"CREATE TEMP TABLE totals AS SELECT *, round(total - parts, 2) + 0.0 gap FROM ({y})")
    save(con, "B1_payment_codes", """
        SELECT payment_type, count(*) FILTER ("year" = 2022) rows_2022, count(*) FILTER ("year" = 2025) rows_2025,
               round(100.0 * count(*) FILTER ("year" = 2022) / (SELECT count(*) FROM totals WHERE "year" = 2022), 2) pct_2022,
               round(100.0 * count(*) FILTER ("year" = 2025) / (SELECT count(*) FROM totals WHERE "year" = 2025), 2) pct_2025
        FROM totals GROUP BY 1 ORDER BY 1""")
    save(con, "B1_yellow_total_consistency", """
        SELECT "year", vendor, CASE WHEN payment_type = 0 THEN 'flex fare' ELSE 'metered' END kind, count(*) AS "rows",
               round(100.0 * count(*) FILTER (abs(gap) < 0.015) / count(*), 2) pct_total_equals_sum,
               mode(gap ORDER BY gap) FILTER (abs(gap) >= 0.015) most_common_gap_usd
        FROM totals GROUP BY ALL ORDER BY 1, 2, 3""")


def b3_duplicates(con) -> None:
    """B3: a duplicate = same category, operator, pickup, dropoff and zones. Reversal = amounts cancel out."""
    con.execute(f"""CREATE TEMP TABLE dup AS SELECT {TRIP_KEY}, count(*) n, min(amount_ex_tip) lo, max(amount_ex_tip) hi
                    FROM trips GROUP BY ALL HAVING count(*) > 1""")
    save(con, "B3_duplicates", """
        SELECT t.category, t."year", max(t.n) AS "rows", count(d.n) groups, coalesce(sum(d.n - 1), 0)::BIGINT extra_rows,
               round(100.0 * coalesce(sum(d.n - 1), 0) / max(t.n), 3) extra_pct,
               count(*) FILTER (d.lo < 0 AND abs(d.lo + d.hi) < 0.005) reversal_groups,
               count(*) FILTER (d.lo = d.hi) identical_amount_groups
        FROM (SELECT category, "year", count(*) n FROM trips GROUP BY ALL) t LEFT JOIN dup d USING (category, "year")
        GROUP BY ALL ORDER BY 1 DESC, 2""")
    # Could a Yellow "Flex Fare" trip (dispatched by an app) also be in HVFHV? Metered trips give the chance level.
    con.execute("""CREATE TEMP TABLE probe AS SELECT "year", payment_type = 0 flex, pickup, dropoff, pu, "do"
                   FROM trips WHERE category = 'Yellow' AND (payment_type = 0 OR hash(pickup, dropoff, pu, "do") % 8 = 0)""")
    save(con, "B3_cross_source", """
        WITH p AS (SELECT *, row_number() OVER () id FROM probe),
             s AS (SELECT *, pickup + to_seconds(k) shifted FROM p, range(-5, 6) r(k)),
             hit AS (SELECT DISTINCT id FROM s JOIN trips h ON h.category = 'HVFHV' AND h."year" = s."year" AND h.pickup = s.shifted
                     AND h.pu = s.pu AND h."do" = s."do" AND abs(epoch(h.dropoff - s.dropoff)) <= 5)
        SELECT "year", CASE WHEN flex THEN 'payment_type 0' ELSE 'metered (1/8 sample, chance level)' END yellow_trips,
               count(*) tested, count(hit.id) matched_within_5s, round(1e4 * count(hit.id) / count(*), 2) per_10000
        FROM p LEFT JOIN hit USING (id) GROUP BY ALL ORDER BY 1, 2""")


def b4_anomalies(con) -> None:
    flags = ", ".join(f"count(*) FILTER ({c}) \"{k}\"" for k, c in ANOMALIES.items())
    con.execute(f"""CREATE TEMP TABLE b4 AS SELECT category, "year", count(*) total, {flags},
                    count(*) FILTER ({' OR '.join(f'({c})' for c in ANOMALIES.values())}) any_reason
                    FROM trips GROUP BY ALL""")
    save(con, "B4_anomalies", """
        SELECT reason, max(n) FILTER (category = 'Yellow' AND "year" = 2022) yellow_2022, max(n) FILTER (category = 'Yellow' AND "year" = 2025) yellow_2025,
               max(n) FILTER (category = 'HVFHV' AND "year" = 2022) hvfhv_2022, max(n) FILTER (category = 'HVFHV' AND "year" = 2025) hvfhv_2025,
               round(100.0 * max(n / total) FILTER (category = 'Yellow' AND "year" = 2022), 4) pct_yellow_2022,
               round(100.0 * max(n / total) FILTER (category = 'Yellow' AND "year" = 2025), 4) pct_yellow_2025,
               round(100.0 * max(n / total) FILTER (category = 'HVFHV' AND "year" = 2022), 4) pct_hvfhv_2022,
               round(100.0 * max(n / total) FILTER (category = 'HVFHV' AND "year" = 2025), 4) pct_hvfhv_2025
        FROM (UNPIVOT b4 ON COLUMNS(* EXCLUDE (category, "year", total)) INTO NAME reason VALUE n)
        GROUP BY reason ORDER BY reason = 'any_reason', yellow_2025 DESC""")
    save(con, "B4_speed_sensitivity", """
        SELECT category, "year", count(*) FILTER (v > 65) over_65mph, count(*) FILTER (v > 80) over_80mph, count(*) FILTER (v > 100) over_100mph,
               round(quantile_cont(v, 0.5), 1) median_mph, round(quantile_cont(v, 0.99), 1) p99_mph, round(quantile_cont(v, 0.999), 1) p999_mph
        FROM (SELECT category, "year", miles / (dur / 3600.0) v FROM trips WHERE dur > 0) GROUP BY ALL ORDER BY 1 DESC, 2""")
    # Distance alone is not an anomaly: long HVFHV trips have a plausible speed, long Yellow trips do not.
    save(con, "B4_long_trips", f"""
        SELECT category, "year", count(*) over_100_miles, count(*) FILTER ({PLAUSIBLE}) with_plausible_speed, max(miles) max_miles
        FROM trips WHERE miles > 100 GROUP BY ALL ORDER BY 1 DESC, 2""")
    save(con, "B4_by_operator", """
        SELECT category, "year", operator, count(*) AS "rows", count(*) FILTER (dur = 0) duration_zero, count(*) FILTER (dur < 0) duration_negative,
               round(100.0 * count(*) FILTER (dur <= 0) / count(*), 3) pct_not_positive
        FROM trips GROUP BY ALL ORDER BY 1 DESC, 2, 3""")


def b5_zones(con) -> None:
    con.execute(f"""CREATE TEMP TABLE zones AS SELECT LocationID::INT id, Borough borough
                    FROM read_csv('{(RAW / 'taxi_zone_lookup.csv').as_posix()}', all_varchar = true)""")
    save(con, "B5_zones", """
        SELECT category, "year", count(*) AS "rows", count(*) FILTER (pu = 264) pickup_264, count(*) FILTER (pu = 265) pickup_265,
               count(*) FILTER ("do" = 264) dropoff_264, count(*) FILTER ("do" = 265) dropoff_265,
               count(*) FILTER (pu IN (264, 265) OR "do" IN (264, 265)) either_unknown,
               round(100.0 * count(*) FILTER (pu IN (264, 265) OR "do" IN (264, 265)) / count(*), 3) pct_unknown,
               count(*) FILTER (pu IS NULL OR "do" IS NULL OR pu NOT IN (SELECT id FROM zones) OR "do" NOT IN (SELECT id FROM zones)) absent_from_table
        FROM trips GROUP BY ALL ORDER BY 1 DESC, 2""")


def b6_timestamps(con) -> None:
    save(con, "B6_format", " UNION ALL ".join(f"""
        SELECT '{'Yellow' if cat == 'yellow' else 'HVFHV'}' category, {y} "year", name AS "column", type AS physical_type, logical_type::VARCHAR logical_type
        FROM parquet_schema('{(RAW / file).as_posix()}') WHERE name LIKE '%datetime'""" for (cat, y), file in FILES.items())
         + " ORDER BY 1 DESC, 2, 3")
    # Reference = trips picked up between 01:00 and 02:00 one week later (same weekday, no clock change).
    save(con, "B6_clock_change", f"""
        WITH d AS (SELECT *, CASE "year" WHEN 2022 THEN DATE '2022-03-13' ELSE DATE '2025-03-09' END change_day FROM trips)
        SELECT category, "year", count(*) FILTER (pickup >= change_day + INTERVAL 2 HOUR AND pickup < change_day + INTERVAL 3 HOUR) pickups_in_missing_hour,
               count(*) FILTER ({DST}) trips_across_change,
               round(avg(dur / 60.0) FILTER ({DST}), 1) avg_min_across,
               round(avg(trip_time / 60.0) FILTER ({DST}), 1) avg_min_across_trip_time,
               round(avg(dur / 60.0) FILTER (pickup >= change_day + INTERVAL 169 HOUR AND pickup < change_day + INTERVAL 170 HOUR
                     AND dropoff >= change_day + INTERVAL 170 HOUR AND dur < {MAX_DURATION_S}), 1) avg_min_same_hour_next_week,
               count(*) FILTER (abs(dur - trip_time) > 1) trip_time_differs,
               count(*) FILTER (abs(dur - trip_time - 3600) <= 1) of_which_one_hour
        FROM d GROUP BY ALL ORDER BY 1 DESC, 2""")


def b6_missing_hour(con) -> None:
    """HVFHV pickups in the hour that does not exist: when was the ride requested?"""
    save(con, "B6_missing_hour_requests", " UNION ALL ".join(f"""
        SELECT {y} "year", hour(request_datetime) request_hour, count(*) trips FROM '{(RAW / FILES['fhvhv', y]).as_posix()}'
        WHERE pickup_datetime >= TIMESTAMP '{day} 02:00' AND pickup_datetime < TIMESTAMP '{day} 03:00' GROUP BY ALL"""
        for y, day in ((2022, "2022-03-13"), (2025, "2025-03-09"))) + " ORDER BY 1, 2")


def b8_impact(con) -> None:
    """B8: each measured problem against the question it distorts, raw value versus value without the problem."""
    con.execute("CREATE TEMP TABLE b8 (question VARCHAR, problem VARCHAR, metric VARCHAR, scope VARCHAR, raw DOUBLE, fixed DOUBLE)")

    def add(question, problem, metric, raw, fixed, where="true", by="category || ' ' || \"year\""):
        con.execute(f"""INSERT INTO b8 SELECT '{question}', '{problem}', '{metric}', {by}, {raw}, {fixed}
                        FROM trips WHERE {where} GROUP BY ALL""")

    add("Q1", "duplicates (reversals)", "trips per day", "count(*) / 31.0", f"count(DISTINCT ({TRIP_KEY})) / 31.0", "category = 'Yellow'")
    sunday_2am = "isodow(pickup) = 7 AND hour(pickup) = 2 AND year(pickup) = \"year\" AND month(pickup) = 3"
    changed = "pickup::DATE IN (DATE '2022-03-13', DATE '2025-03-09')"
    add("Q2", "clock change", "mean pickups on a Sunday between 02:00 and 03:00", "count(*) / max(CASE \"year\" WHEN 2022 THEN 4 ELSE 5 END)",
        f"count(*) FILTER (NOT {changed}) / max(CASE \"year\" WHEN 2022 THEN 3 ELSE 4 END)", sunday_2am)
    add("Q3", "dropoff outside NYC or unknown", "% of trips with a usable origin and destination", "100.0",
        "100.0 * count(*) FILTER (pu < 264 AND \"do\" < 264) / count(*)")
    add("Q4", "zero, negative or > 6 h durations", "mean duration (min)", "avg(dur) / 60",
        f"avg(dur) FILTER (dur > 0 AND dur <= {MAX_DURATION_S}) / 60")
    add("Q4", "clock change", "mean duration of trips across 02:00 (min)", "avg(dur) / 60", "avg(dur - 3600) / 60", DST)
    add("Q5", "impossible distances", "mean distance (miles)", "avg(miles)", f"avg(miles) FILTER ({PLAUSIBLE})")
    add("Q5", "fare field has a different meaning", "mean charged amount (USD, raw = fare field)", "avg(fare)", "avg(amount_ex_tip)")
    add("Q5", "negative rows (reversals)", "mean charged amount (USD)", "avg(amount_ex_tip)", "avg(amount_ex_tip) FILTER (amount_ex_tip >= 0)",
        "category = 'Yellow'")
    add("Q6", "airport_fee missing or 0", "% of trips picked up at JFK or LGA (raw = airport_fee > 0)", "100.0 * count(*) FILTER (airport_fee > 0) / count(*)",
        "100.0 * count(*) FILTER (pu IN (132, 138)) / count(*)", "category = 'Yellow'")
    save(con, "B8_impact", """SELECT question, problem, metric, scope, round(raw, 2) raw, round(fixed, 2) fixed,
                              round(100 * (raw - fixed) / fixed, 1) bias_pct FROM b8 ORDER BY 1, 2, 4 DESC""")


def main() -> None:
    start = time.perf_counter()
    OUT.mkdir(exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '9GB'; SET temp_directory = '{(ROOT / 'data' / 'tmp').as_posix()}'")
    b1_b2_schema_and_nulls(con)
    b1_codes_and_totals(con)
    raw = RAW.as_posix()
    con.execute(STAGING.format(y=2022, raw=raw, cbd=""))
    con.execute(STAGING.format(y=2025, raw=raw, cbd="+ cbd_congestion_fee").replace("CREATE TEMP TABLE trips AS", "INSERT INTO trips", 1))
    expected = sum(f["rows"] for name, f in json.loads((ROOT / "sources.lock.json").read_text("utf-8")).items() if "tripdata" in name)
    staged = con.execute("SELECT count(*) FROM trips").fetchone()[0]
    if staged != expected:
        raise RuntimeError(f"{staged:,} rows staged, {expected:,} in sources.lock.json")
    con.execute("ALTER TABLE trips ADD COLUMN dur DOUBLE; UPDATE trips SET dur = epoch(dropoff - pickup)")
    for step in (b3_duplicates, b4_anomalies, b5_zones, b6_timestamps, b6_missing_hour, b8_impact):
        t = time.perf_counter()
        step(con)
        print(f"   [{step.__name__}: {time.perf_counter() - t:.1f} s]")
    print(f"\nAudit finished in {time.perf_counter() - start:.0f} s")


if __name__ == "__main__":
    main()
