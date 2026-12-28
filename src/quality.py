"""E3 and E4: rows changed by the pipeline, and the same five quality metrics before and after it.

"Before" reads the raw files. "After" reads the integrated model, joined to its source rows when a metric
needs a field that the model does not store (dropoff time, price components).
"""

from audit import FILES, MAX_DURATION_S, MAX_SPEED_MPH, RAW, save
from transform import CLOCK_CHANGE, LABEL, MODEL, connect, open_model

# Price coherence, Yellow: the total must equal the components to the cent. Each surcharge may be counted apart
# or already be inside "extra" (vendor 1), and a NULL congestion surcharge (Flex Fare) may still be charged at 2.50.
YELLOW = """
    SELECT file_row_number source_row, VendorID::VARCHAR operator_id, tpep_pickup_datetime pickup, tpep_dropoff_datetime dropoff,
           PULocationID pu, DOLocationID dz, epoch(tpep_dropoff_datetime - tpep_pickup_datetime) dur, trip_distance miles,
           fare_amount fare, round(total_amount - tip_amount, 2) amount,
           round(100 * (total_amount - fare_amount - extra - mta_tax - tip_amount - tolls_amount - improvement_surcharge))::BIGINT rest,
           round(100 * coalesce(congestion_surcharge, 2.5))::BIGINT c, round(100 * coalesce(airport_fee, 0))::BIGINT a, {cbd} b,
           rest IN (0, c, a, b, c + a, c + b, a + b, c + a + b) total_explained
    FROM {raw}"""
# HVFHV publishes no total: only the sign of the fare and of the rebuilt amount can be checked.
HVFHV = """
    SELECT file_row_number source_row, hvfhs_license_num operator_id, pickup_datetime pickup, dropoff_datetime dropoff,
           PULocationID pu, DOLocationID dz, trip_time dur, trip_miles miles, base_passenger_fare fare,
           round(base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge + airport_fee {cbd}, 2) amount, true total_explained
    FROM {raw}"""


def quality_sql(cat: str, year: int, raw: str, fact: str) -> str:
    """One row: total and passing rows of each metric, before and after. raw must expose file_row_number."""
    yellow, day = cat == "yellow", CLOCK_CHANGE[year]
    if yellow:
        src = YELLOW.format(raw=raw, cbd="round(100 * cbd_congestion_fee)::BIGINT" if year >= 2025 else "0")
        wrong_clock = f"pickup < TIMESTAMP '{day} 02:00' AND dropoff >= TIMESTAMP '{day} 03:00'"
    else:
        src = HVFHV.format(raw=raw, cbd="+ cbd_congestion_fee" if year >= 2025 else "")
        wrong_clock = f"pickup >= TIMESTAMP '{day} 02:00' AND pickup < TIMESTAMP '{day} 03:00'"
    month = f"BETWEEN DATE '{year}-03-01' AND DATE '{year}-03-31'"
    return f"""
    WITH s AS ({src}),
    j AS (SELECT s.*, f.fare_usd, f.amount_ex_tip_usd, f.source_row IS NOT NULL kept,
            pickup IS NOT NULL AND pu IS NOT NULL AND dz IS NOT NULL AND dur IS NOT NULL AND s.miles IS NOT NULL AND amount IS NOT NULL full0,
            coalesce(pickup::DATE {month} AND NOT ({wrong_clock}) AND dur > 0 AND dur <= {MAX_DURATION_S} AND s.miles > 0
                     AND s.miles / (dur / 3600.0) <= {MAX_SPEED_MPH} AND amount > 0, false) valid0,
            fare >= 0 AND amount > 0 AND total_explained price0,
            pu IN (SELECT zone_id FROM dim_zone) AND dz IN (SELECT zone_id FROM dim_zone) fk0,
            f.duration_s IS NOT NULL AND f.miles IS NOT NULL AND f.amount_ex_tip_usd IS NOT NULL full1,
            f.pickup_date {month} AND coalesce(f.duration_s > 0 AND f.duration_s <= {MAX_DURATION_S}, true) AND coalesce(f.miles > 0, true)
                     AND coalesce(f.miles / (f.duration_s / 3600.0) <= {MAX_SPEED_MPH}, true) AND coalesce(f.amount_ex_tip_usd > 0, true) valid1,
            f.fare_usd IS NOT NULL AND f.amount_ex_tip_usd IS NOT NULL price_known,
            f.pickup_zone_id IN (SELECT zone_id FROM dim_zone) AND f.dropoff_zone_id IN (SELECT zone_id FROM dim_zone) fk1
          FROM s LEFT JOIN {fact} f USING (source_row)),
    keys AS (SELECT count(*) k0, count(*) FILTER (k) k1 FROM (SELECT bool_or(kept) k FROM j GROUP BY operator_id, pickup, dropoff, pu, dz))
    SELECT count(*) n0, count(*) FILTER (kept) n1, any_value(k0) unique0, any_value(k1) unique1,
           count(*) FILTER (full0) complete0, count(*) FILTER (kept AND full1) complete1,
           count(*) FILTER (valid0) valid0, count(*) FILTER (kept AND valid1) valid1,
           count(*) FILTER (price0) price0, count(*) FILTER (kept AND price_known AND total_explained AND fare_usd >= 0 AND amount_ex_tip_usd > 0) price1,
           count(*) FILTER (kept AND price_known) price_n1,
           count(*) FILTER (fk0) fk0, count(*) FILTER (kept AND fk1) fk1,
           count(*) FILTER (full0 AND valid0) usable0, count(*) FILTER (kept AND full1 AND valid1) usable1
    FROM j, keys"""


# metric -> (denominator before, passing before, denominator after, passing after)
METRICS = {
    "completeness": ("n0", "complete0", "n1", "complete1"),
    "uniqueness": ("n0", "unique0", "n1", "unique1"),
    "validity": ("n0", "valid0", "n1", "valid1"),
    "price_coherence": ("n0", "price0", "price_n1", "price1"),
    "referential_integrity": ("n0", "fk0", "n1", "fk1"),
    "usable_rows": ("n0", "usable0", "n1", "usable1"),
}


def main() -> None:
    con = connect()
    open_model(con)
    con.execute("CREATE TEMP TABLE m (position INT, metric VARCHAR, category VARCHAR, y INT, n0 BIGINT, ok0 BIGINT, n1 BIGINT, ok1 BIGINT)")
    for (cat, year), file in FILES.items():
        cursor = con.execute(quality_sql(cat, year, f"read_parquet('{(RAW / file).as_posix()}', file_row_number = true)",
                                         f"read_parquet('{(MODEL / f'fact_{cat}_{year}').as_posix()}.parquet')"))
        row = dict(zip([d[0] for d in cursor.description], cursor.fetchone()))
        con.executemany("INSERT INTO m VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        [(i, name, LABEL[cat], year, *(row[k] for k in keys)) for i, (name, keys) in enumerate(METRICS.items())])
    save(con, "E4_quality", """
        SELECT metric, category, y AS "year", round(100.0 * ok0 / n0, 3) before_pct, round(100.0 * ok1 / n1, 3) after_pct,
               n0 rows_before, n0 - ok0 failing_before, n1 rows_after, n1 - ok1 failing_after
        FROM m ORDER BY position, category DESC, y""")
    # A row can be hit by several rules, so rows are counted once per kind of change. HVFHV R6 changes no value.
    save(con, "E3_rows_by_action", f"""
        WITH f AS (SELECT category, "year", string_split(rules, ',') r FROM fact),
        c AS (SELECT category, "year", count(*) kept,
                     count(*) FILTER (list_contains(r, 'R7') OR (category = 'Yellow' AND list_contains(r, 'R6'))) corrected,
                     count(*) FILTER (list_has_any(r, ['R8', 'R9', 'R10', 'R11', 'R12', 'R13'])) value_set_to_null,
                     count(*) FILTER (list_contains(r, 'R14')) tip_set_to_null,
                     count(*) FILTER (list_has_any(r, ['R7', 'R8', 'R9', 'R10', 'R11', 'R12', 'R13', 'R14'])
                                      OR (category = 'Yellow' AND list_contains(r, 'R6'))) changed
              FROM f GROUP BY category, "year")
        SELECT category, "year", b.rows_in, b.removed, b.quarantined, c.corrected, c.value_set_to_null, c.tip_set_to_null, c.kept - c.changed AS unchanged, b.rows_out
        FROM c JOIN read_csv('{(RAW.parents[1] / 'results' / 'C4_row_balance.csv').as_posix()}') b USING (category, "year") ORDER BY 1 DESC, 2""")


if __name__ == "__main__":
    main()
