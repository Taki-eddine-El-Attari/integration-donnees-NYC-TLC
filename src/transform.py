"""Build the integrated star schema from the raw files: one row per real trip, common units and meanings.

Rules R1 to R14 are listed in RULES. A row is removed only when it duplicates another one (R1 to R3),
quarantined when it cannot be repaired (R4, R5); otherwise only the wrong value is corrected or set to NULL.
Every row keeps its source file, source row number and the rules applied to it (lineage).
"""

import time

import duckdb

from audit import FILES, MAX_DURATION_S, MAX_SPEED_MPH, OUT, RAW, ROOT, save

MODEL = ROOT / "data" / "integrated"
LABEL = {"yellow": "Yellow", "fhvhv": "HVFHV"}
# 02:00 does not exist in New York on these days: clocks go from 02:00 to 03:00.
CLOCK_CHANGE = {2022: "2022-03-13", 2025: "2025-03-09"}

RULES = {
    "R1": ("removed", "Reversal row: negative total, a positive row has the same operator, pickup and origin"),
    "R2": ("removed", "Cancelled row replaced by another positive row of the same trip"),
    "R3": ("removed", "Same key and same total as an earlier row"),
    "R4": ("quarantined", "Negative Yellow total without any positive row"),
    "R5": ("quarantined", "Pickup outside the month of the file"),
    "R6": ("corrected", "Trip across the clock change: Yellow duration minus 1 h, HVFHV uses trip_time"),
    "R7": ("corrected", "HVFHV pickup in the hour that does not exist: moved back 1 h"),
    "R8": ("set to null", "Duration <= 0 or > 6 h"),
    "R9": ("set to null", "Distance equal to 0"),
    "R10": ("set to null", f"Speed > {MAX_SPEED_MPH} mph (distance and duration), or > 100 miles without a valid duration (distance)"),
    "R11": ("set to null", "Amount of a cancelled trip that has no replacement row"),
    "R12": ("set to null", "Amount excluding tips <= 0"),
    "R13": ("set to null", "Negative fare field"),
    "R14": ("set to null", "Yellow tip not paid by card, so not recorded reliably"),
}

YELLOW = """
    SELECT file_row_number source_row, VendorID::VARCHAR operator_id, payment_type::INT payment_type,
           tpep_pickup_datetime pickup, tpep_dropoff_datetime dropoff, NULL::BIGINT trip_time,
           PULocationID::INT pu, DOLocationID::INT dz, trip_distance miles, fare_amount fare, tip_amount tip,
           total_amount total, round(total_amount - tip_amount, 2) amount
    FROM read_parquet('{path}', file_row_number = true)"""
HVFHV = """
    SELECT file_row_number source_row, hvfhs_license_num operator_id, -1 payment_type,
           pickup_datetime pickup, dropoff_datetime dropoff, trip_time,
           PULocationID::INT pu, DOLocationID::INT dz, trip_miles miles, base_passenger_fare fare, tips tip,
           round(base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge + airport_fee {cbd}, 2) amount,
           round(amount + tips, 2) total
    FROM read_parquet('{path}', file_row_number = true)"""

# Yellow only: billing rows of the same trip. HVFHV has no reversal (audit B3), only R3 applies.
YELLOW_BILLING = """
    billed AS (SELECT *, total > 0 AND bool_or(total < 0) OVER (PARTITION BY operator_id, pickup, dropoff, pu, dz, round(abs(total), 2)) cancelled FROM src),
    trip AS (SELECT *, bool_or(total > 0) OVER same_start has_positive, bool_or(total > 0 AND NOT cancelled) OVER same_start has_valid
             FROM billed WINDOW same_start AS (PARTITION BY operator_id, pickup, pu)),"""
HVFHV_BILLING = "trip AS (SELECT *, false cancelled, false has_positive, false has_valid FROM src),"


def integrated_sql(cat: str, year: int, path: str) -> str:
    """SQL of the whole transformation for one source file. status = rule that removes or quarantines the row."""
    yellow = cat == "yellow"
    src = YELLOW.format(path=path) if yellow else HVFHV.format(path=path, cbd="+ cbd_congestion_fee" if year >= 2025 else "")
    day = CLOCK_CHANGE[year]
    crosses = f"pickup < TIMESTAMP '{day} 02:00' AND dropoff >= TIMESTAMP '{day} 03:00'"
    missing_hour = f"pickup >= TIMESTAMP '{day} 02:00' AND pickup < TIMESTAMP '{day} 03:00'"
    duration = f"epoch(dropoff - pickup) - CASE WHEN {crosses} THEN 3600 ELSE 0 END" if yellow else "trip_time"
    return f"""
    WITH src AS ({src}),
    {YELLOW_BILLING if yellow else HVFHV_BILLING}
    ranked AS (SELECT *, row_number() OVER (PARTITION BY operator_id, pickup, dropoff, pu, dz, total ORDER BY source_row) copy,
                      ({duration})::BIGINT dur, {crosses} crosses, {missing_hour} missing_hour FROM trip),
    flagged AS (SELECT *, dur <= 0 OR dur > {MAX_DURATION_S} bad_dur,
                       (dur > 0 AND dur <= {MAX_DURATION_S} AND miles / (dur / 3600.0) > {MAX_SPEED_MPH}) bad_speed,
                       ((dur <= 0 OR dur > {MAX_DURATION_S}) AND miles > 100) unverifiable FROM ranked)
    SELECT '{LABEL[cat]}' category, {year} "year", operator_id, payment_type,
           CASE WHEN missing_hour AND {not yellow} THEN pickup - INTERVAL 1 HOUR ELSE pickup END pickup_ts,
           pickup_ts::DATE pickup_date, hour(pickup_ts)::TINYINT pickup_hour, pu pickup_zone_id, dz dropoff_zone_id,
           CASE WHEN miles > 0 AND NOT bad_speed AND NOT unverifiable THEN miles END miles,
           CASE WHEN NOT bad_dur AND NOT bad_speed THEN dur::INT END duration_s,
           CASE WHEN fare >= 0 THEN fare END fare_usd,
           CASE WHEN amount > 0 AND NOT cancelled THEN amount END amount_ex_tip_usd,
           CASE WHEN {'payment_type = 1' if yellow else 'true'} THEN tip END tip_usd,
           CASE WHEN 264 IN (pu, dz) THEN 'low' WHEN 265 IN (pu, dz) THEN 'medium' ELSE 'high' END geo_confidence,
           concat_ws(',', CASE WHEN crosses THEN 'R6' END, CASE WHEN missing_hour AND {not yellow} THEN 'R7' END,
                     CASE WHEN bad_dur THEN 'R8' END, CASE WHEN miles = 0 THEN 'R9' END,
                     CASE WHEN bad_speed OR unverifiable THEN 'R10' END, CASE WHEN cancelled THEN 'R11' END,
                     CASE WHEN amount <= 0 THEN 'R12' END, CASE WHEN fare < 0 THEN 'R13' END,
                     CASE WHEN {'payment_type <> 1' if yellow else 'false'} THEN 'R14' END) rules,
           CASE WHEN {yellow} AND total < 0 AND has_positive THEN 'R1' WHEN cancelled AND has_valid THEN 'R2' WHEN copy > 1 THEN 'R3'
                WHEN {yellow} AND total < 0 THEN 'R4' WHEN pickup < DATE '{year}-03-01' OR pickup >= DATE '{year}-04-01' THEN 'R5' END status,
           '{path.rsplit('/', 1)[-1]}' source_file, source_row
    FROM flagged"""


DIMENSIONS = {
    "dim_zone": """
        SELECT LocationID::INT zone_id, CASE LocationID WHEN '264' THEN 'Unknown' WHEN '265' THEN 'Outside NYC' ELSE Borough END borough,
               CASE LocationID WHEN '264' THEN 'Unknown' ELSE Zone END zone_name, service_zone, LocationID IN ('1', '132', '138') is_airport,
               CASE LocationID WHEN '264' THEN 'low' WHEN '265' THEN 'medium' ELSE 'high' END confidence
        FROM read_csv('{raw}/taxi_zone_lookup.csv', all_varchar = true) ORDER BY 1""",
    "dim_date": """
        SELECT d::DATE date_day, year(d) "year", isodow(d) iso_weekday, isodow(d) >= 6 is_weekend,
               d::DATE IN (DATE '2022-03-13', DATE '2025-03-09') is_clock_change
        FROM (SELECT unnest(generate_series(TIMESTAMP '2022-03-01', TIMESTAMP '2022-03-31', INTERVAL 1 DAY)) d
              UNION ALL SELECT unnest(generate_series(TIMESTAMP '2025-03-01', TIMESTAMP '2025-03-31', INTERVAL 1 DAY))) ORDER BY 1""",
    # Names from the official data dictionaries. Vendor 5 is in the data but not in the dictionary.
    "dim_operator": """
        SELECT * FROM (VALUES ('1', 'Yellow', 'Creative Mobile Technologies'), ('2', 'Yellow', 'Curb Mobility'), ('5', 'Yellow', 'Undocumented'),
            ('6', 'Yellow', 'Myle Technologies'), ('7', 'Yellow', 'Helix'), ('HV0003', 'HVFHV', 'Uber'), ('HV0005', 'HVFHV', 'Lyft'))
            t(operator_id, category, operator_name) ORDER BY 1""",
    "dim_payment": """
        SELECT * FROM (VALUES (-1, 'Not provided (HVFHV)'), (0, 'Flex Fare'), (1, 'Credit card'), (2, 'Cash'), (3, 'No charge'),
            (4, 'Dispute'), (5, 'Unknown'), (6, 'Voided trip')) t(payment_type, payment_label) ORDER BY 1""",
}

# Derived variables (C5): computed on read, so they can never disagree with the stored columns.
ENRICHED = """
CREATE OR REPLACE VIEW trips AS
SELECT f.*, d.is_weekend, d.iso_weekday, p.borough pickup_borough, z.borough dropoff_borough,
       p.is_airport OR z.is_airport is_airport_trip,
       miles / (duration_s / 3600.0) speed_mph, amount_ex_tip_usd / miles amount_per_mile,
       CASE WHEN pickup_hour < 6 THEN 'night' WHEN pickup_hour < 10 THEN 'morning peak' WHEN pickup_hour < 16 THEN 'midday'
            WHEN pickup_hour < 20 THEN 'evening peak' ELSE 'evening' END time_slot
FROM {fact} f JOIN dim_date d ON d.date_day = f.pickup_date
JOIN dim_zone p ON p.zone_id = f.pickup_zone_id JOIN dim_zone z ON z.zone_id = f.dropoff_zone_id"""

# (check, SQL returning the number of failing rows). Any failure stops the pipeline.
CHECKS = [
    ("lineage_key_unique", "SELECT count(*) - count(DISTINCT (source_file, source_row)) FROM fact"),
    ("pickup_in_file_month", "SELECT count(*) FROM fact WHERE year(pickup_ts) <> \"year\" OR month(pickup_ts) <> 3"),
    ("no_pickup_in_missing_hour", "SELECT count(*) FROM fact WHERE pickup_date IN (DATE '2022-03-13', DATE '2025-03-09') AND pickup_hour = 2"),
    ("duration_valid_or_null", f"SELECT count(*) FROM fact WHERE duration_s <= 0 OR duration_s > {MAX_DURATION_S}"),
    ("miles_valid_or_null", "SELECT count(*) FROM fact WHERE miles <= 0"),
    ("speed_valid_or_null", f"SELECT count(*) FROM fact WHERE miles / (duration_s / 3600.0) > {MAX_SPEED_MPH}"),
    ("amount_valid_or_null", "SELECT count(*) FROM fact WHERE amount_ex_tip_usd <= 0 OR fare_usd < 0"),
    ("fk_zone", "SELECT count(*) FROM fact WHERE pickup_zone_id NOT IN (SELECT zone_id FROM dim_zone) OR dropoff_zone_id NOT IN (SELECT zone_id FROM dim_zone)"),
    ("fk_date", "SELECT count(*) FROM fact ANTI JOIN dim_date ON date_day = pickup_date"),
    ("fk_operator", "SELECT count(*) FROM fact ANTI JOIN dim_operator USING (operator_id, category)"),
    ("fk_payment", "SELECT count(*) FROM fact ANTI JOIN dim_payment USING (payment_type)"),
]


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '9GB'; SET temp_directory = '{(ROOT / 'data' / 'tmp').as_posix()}'")
    return con


def open_model(con) -> None:
    """Views on the stored model: fact, dim_*, quarantine and the enriched view trips."""
    con.execute(f"CREATE OR REPLACE VIEW fact AS FROM read_parquet('{MODEL.as_posix()}/fact_*.parquet')")
    for name in (*DIMENSIONS, "quarantine"):
        con.execute(f"CREATE OR REPLACE VIEW {name} AS FROM read_parquet('{(MODEL / name).as_posix()}.parquet')")
    con.execute(ENRICHED.format(fact="fact"))


def build(con) -> None:
    MODEL.mkdir(parents=True, exist_ok=True)
    con.execute("CREATE TEMP TABLE effects (category VARCHAR, y INT, rule VARCHAR, n BIGINT)")
    con.execute("CREATE TEMP TABLE rejected (category VARCHAR, y INT, rule VARCHAR, source_file VARCHAR, source_row BIGINT)")
    for (cat, year), file in FILES.items():
        con.execute(f"CREATE OR REPLACE TEMP TABLE staged AS {integrated_sql(cat, year, (RAW / file).as_posix())}")
        con.execute(f"""COPY (SELECT * EXCLUDE (status) FROM staged WHERE status IS NULL ORDER BY pickup_ts, source_row)
                        TO '{(MODEL / f'fact_{cat}_{year}').as_posix()}.parquet' (FORMAT parquet, COMPRESSION zstd)""")
        con.execute("""INSERT INTO effects SELECT category, "year", 'rows_in', count(*) FROM staged GROUP BY ALL
                       UNION ALL SELECT category, "year", 'rows_out', count(*) FROM staged WHERE status IS NULL GROUP BY ALL
                       UNION ALL SELECT category, "year", status, count(*) FROM staged WHERE status IS NOT NULL GROUP BY ALL
                       UNION ALL SELECT category, "year", r, count(*) FROM (SELECT category, "year", unnest(string_split(rules, ',')) r
                                 FROM staged WHERE status IS NULL AND rules <> '') GROUP BY ALL""")
        con.execute("""INSERT INTO rejected SELECT category, "year", status, source_file, source_row FROM staged WHERE status IN ('R4', 'R5')""")
    con.execute("DROP TABLE staged")
    con.execute(f"COPY (FROM rejected ORDER BY source_file, source_row) TO '{(MODEL / 'quarantine').as_posix()}.parquet' (FORMAT parquet)")
    for name, sql in DIMENSIONS.items():
        con.execute(f"COPY ({sql.format(raw=RAW.as_posix())}) TO '{(MODEL / name).as_posix()}.parquet' (FORMAT parquet)")


def report(con) -> None:
    con.execute("CREATE TEMP TABLE rules (rule VARCHAR, position INT, action VARCHAR, description VARCHAR)")
    con.executemany("INSERT INTO rules VALUES (?, ?, ?, ?)", [(k, int(k[1:]), *v) for k, v in RULES.items()])
    cell = "coalesce(sum(n) FILTER (category = '{}' AND y = {}), 0)::BIGINT {}_{}"
    cells = ", ".join(cell.format(LABEL[c], y, LABEL[c].lower(), y) for c, y in FILES)
    save(con, "C4_rule_effects", f"SELECT rule, action, description, {cells} FROM rules LEFT JOIN effects USING (rule) GROUP BY ALL ORDER BY any_value(position)")
    save(con, "C4_row_balance", """
        SELECT category, y AS "year", sum(n) FILTER (rule = 'rows_in')::BIGINT rows_in,
               coalesce(sum(n) FILTER (rule IN ('R1', 'R2', 'R3')), 0)::BIGINT removed,
               coalesce(sum(n) FILTER (rule IN ('R4', 'R5')), 0)::BIGINT quarantined, sum(n) FILTER (rule = 'rows_out')::BIGINT rows_out
        FROM effects GROUP BY ALL ORDER BY 1 DESC, 2""")
    unbalanced = con.execute("""SELECT count(*) FROM (SELECT sum(CASE WHEN rule = 'rows_in' THEN n WHEN rule IN ('R1', 'R2', 'R3', 'R4', 'R5', 'rows_out') THEN -n
                                ELSE 0 END) d FROM effects GROUP BY category, y) WHERE d <> 0""").fetchone()[0]
    if unbalanced:
        raise RuntimeError("Rows in <> rows out + removed + quarantined")
    save(con, "C6_geo_confidence", """
        SELECT category, "year", geo_confidence, count(*) trips, round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY category, "year"), 3) pct
        FROM fact GROUP BY category, "year", geo_confidence ORDER BY 1 DESC, 2, 3""")
    failed = [(name, n) for name, sql in CHECKS if (n := con.execute(sql).fetchone()[0])]
    if failed:
        raise RuntimeError(f"Integrated data checks failed: {failed}")
    print(f"\n{len(CHECKS)} checks passed")


def main() -> None:
    start = time.perf_counter()
    OUT.mkdir(exist_ok=True)
    con = connect()
    build(con)
    print(f"Model written in {time.perf_counter() - start:.0f} s")
    open_model(con)
    report(con)
    print(f"Transformation finished in {time.perf_counter() - start:.0f} s")


if __name__ == "__main__":
    main()
