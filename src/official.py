"""E6: integrated model against the monthly indicators published by the TLC (reference/tlc_monthly_indicators.csv).

The official file is updated every month, so its four useful rows are kept in the project instead of being downloaded again.
Trips per day = month count / 31, which is how the official figure is built.
"""

from audit import FILES, RAW, ROOT, save
from transform import connect, open_model

# Simple filters on the raw Yellow file: does one of them give the official number of trips?
FILTERS = {
    "raw rows": "count(*)",
    "total >= 0": "count(*) FILTER (total_amount >= 0)",
    "duration > 0": "count(*) FILTER (tpep_dropoff_datetime > tpep_pickup_datetime)",
    "distance > 0": "count(*) FILTER (trip_distance > 0)",
    "distinct trips (B3 key)": "count(DISTINCT (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID))",
    "no dispute, no charge or void": "count(*) FILTER (payment_type NOT IN (3, 4, 6))",
    "metered only (no Flex Fare)": "count(*) FILTER (payment_type <> 0)",
}


def main() -> None:
    con = connect()
    open_model(con)
    con.execute(f"""CREATE TEMP TABLE official AS SELECT *, left("month", 4)::INT y, CASE license_class WHEN 'Yellow' THEN 'Yellow' ELSE 'HVFHV' END category
                    FROM read_csv('{(ROOT / 'reference' / 'tlc_monthly_indicators.csv').as_posix()}', types = {{'month': 'VARCHAR'}})""")
    raw = " UNION ALL ".join(f"""
        SELECT '{'Yellow' if cat == 'yellow' else 'HVFHV'}' category, {y} y, count(*) / 31 trips,
               {'sum(total_amount - tip_amount) / 31' if cat == 'yellow' else 'NULL::DOUBLE'} farebox,
               {'avg(epoch(tpep_dropoff_datetime - tpep_pickup_datetime)) / 60' if cat == 'yellow' else 'avg(trip_time) / 60'} AS minutes,
               {'100.0 * count(*) FILTER (payment_type = 1) / count(*)' if cat == 'yellow' else 'NULL::DOUBLE'} card,
               {'100.0 * count(*) FILTER (payment_type = 1) / count(*) FILTER (payment_type <> 0)' if cat == 'yellow' else 'NULL::DOUBLE'} card_metered
        FROM read_parquet('{(RAW / file).as_posix()}')""" for (cat, y), file in FILES.items())
    con.execute(f"""CREATE TEMP TABLE compared AS WITH raw AS ({raw}),
        model AS (SELECT category, "year" y, count(*) / 31 trips, CASE category WHEN 'Yellow' THEN sum(amount_ex_tip_usd) / 31 END farebox, avg(duration_s) / 60 AS minutes,
                         CASE category WHEN 'Yellow' THEN 100.0 * count(*) FILTER (payment_type = 1) / count(*) END card,
                         CASE category WHEN 'Yellow' THEN 100.0 * count(*) FILTER (payment_type = 1) / count(*) FILTER (payment_type <> 0) END card_metered FROM fact GROUP BY category, "year")
        SELECT category, y, unnest([{{'i': 1, 'metric': 'trips per day', 'official': o.trips_per_day::DOUBLE, 'raw': r.trips, 'integrated': m.trips}},
                                    {{'i': 2, 'metric': 'amount per day without tips (USD)', 'official': o.farebox_per_day_usd::DOUBLE, 'raw': r.farebox, 'integrated': m.farebox}},
                                    {{'i': 3, 'metric': 'minutes per trip', 'official': o.avg_minutes_per_trip::DOUBLE, 'raw': r.minutes, 'integrated': m.minutes}},
                                    {{'i': 4, 'metric': 'paid by card (%)', 'official': o.pct_credit_card::DOUBLE, 'raw': r.card, 'integrated': m.card}},
                                    {{'i': 5, 'metric': 'paid by card, without Flex Fare (%)', 'official': o.pct_credit_card::DOUBLE, 'raw': r.card_metered, 'integrated': m.card_metered}}], recursive := true)
        FROM official o JOIN raw r USING (category, y) JOIN model m USING (category, y)""")
    save(con, "E6_official_comparison", """
        SELECT metric, category, y AS "year", official, round(raw, 2) raw, round(integrated, 2) integrated,
               round(100 * (raw / official - 1), 3) raw_gap_pct, round(100 * (integrated / official - 1), 3) integrated_gap_pct
        FROM compared WHERE official IS NOT NULL ORDER BY i, category DESC, y""")
    tests = " UNION ALL ".join(f"""SELECT {i} i, '{name}' trips_kept, {y} y, {sql} / 31 per_day FROM read_parquet('{(RAW / FILES['yellow', y]).as_posix()}')"""
                               for i, (name, sql) in enumerate(FILTERS.items()) for y in (2022, 2025))
    tests += f""" UNION ALL SELECT {len(FILTERS)}, 'integrated model (R1 to R5)', "year", count(*) / 31 FROM fact WHERE category = 'Yellow' GROUP BY "year" """
    save(con, "E6_yellow_filters", f"""
        SELECT trips_kept, round(max(per_day) FILTER (y = 2022))::BIGINT per_day_2022, round(max(per_day) FILTER (y = 2025))::BIGINT per_day_2025,
               round(max(100 * (per_day / trips_per_day - 1)) FILTER (y = 2022), 2) gap_pct_2022, round(max(100 * (per_day / trips_per_day - 1)) FILTER (y = 2025), 2) gap_pct_2025
        FROM ({tests}) JOIN (SELECT y, trips_per_day FROM official WHERE category = 'Yellow') USING (y) GROUP BY i, trips_kept ORDER BY i""")


if __name__ == "__main__":
    main()
