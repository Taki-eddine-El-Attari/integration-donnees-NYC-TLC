"""G2 to G4: re-identification risk, publishable aggregate and effect of sampling, on the complete integrated model.

A combination holding fewer than K trips is considered risky. Category and year are always part of the combination, since the TLC publishes one file for each.
Output: results/G2_*.csv, G3_*.csv, G4_*.csv and data/integrated/public_flows.parquet, the only table meant to be shared.
"""

from audit import OUT, save
from transform import MODEL, connect, open_model

K = 5
SEED = 42
PAIR = "pickup_zone_id, dropoff_zone_id"
# What someone knows about a trip, from the most to the least precise.
LEVELS = {
    "two zones, second": f"{PAIR}, pickup_ts",
    "two zones, minute": f"{PAIR}, date_trunc('minute', pickup_ts)",
    "pickup zone only, minute": "pickup_zone_id, date_trunc('minute', pickup_ts)",
    "two zones, date and hour": f"{PAIR}, pickup_date, pickup_hour",
    "two zones, hour of the day": f"{PAIR}, pickup_hour",
    "two zones, time slot and weekend": f"{PAIR}, time_slot, is_weekend",
    "two boroughs, date and hour": "pickup_borough, dropoff_borough, pickup_date, pickup_hour",
    "two boroughs, hour of the day": "pickup_borough, dropoff_borough, pickup_hour",
}
RISK = f"""count(*) combinations, count(*) FILTER (n < {K}) below_{K}, round(100.0 * count(*) FILTER (n < {K}) / count(*), 2) below_{K}_pct,
           sum(n)::BIGINT trips, coalesce(sum(n) FILTER (n < {K}), 0)::BIGINT trips_below_{K}, round(100.0 * coalesce(sum(n) FILTER (n < {K}), 0) / sum(n), 2) trips_below_{K}_pct,
           count(*) FILTER (n = 1) unique_trips, round(100.0 * count(*) FILTER (n = 1) / sum(n), 2) unique_trips_pct"""
SAMPLE = f"hash(source_row, {SEED}) % 4 = 0"


def privacy(con) -> None:
    save(con, "G2_risk_by_level", " UNION ALL ".join(f"SELECT {i} position, '{name}' known, {RISK} FROM (SELECT count(*) n FROM trips GROUP BY category, \"year\", {keys})"
                                                     for i, (name, keys) in enumerate(LEVELS.items(), 1)) + " ORDER BY 1")
    save(con, "G2_risk_by_source", f"""SELECT category, "year", {RISK} FROM (SELECT category, "year", count(*) n FROM trips
         GROUP BY category, "year", {LEVELS['two zones, date and hour']}) GROUP BY ALL ORDER BY 1 DESC, 2""")
    path = f"{(MODEL / 'public_flows').as_posix()}.parquet"
    con.execute(f"""COPY (SELECT category, "year", {PAIR}, time_slot, is_weekend, count(*) trips,
                                 round(median(duration_s) / 60) median_minutes, round(median(amount_ex_tip_usd)) median_amount_usd
                          FROM trips GROUP BY ALL HAVING count(*) >= {K} ORDER BY ALL) TO '{path}' (FORMAT parquet, COMPRESSION zstd)""")
    size = (MODEL / "public_flows.parquet").stat().st_size
    save(con, "G3_public_table", f"""SELECT category, "year", count(*) "rows", sum(trips)::BIGINT trips, round(100.0 * sum(trips) / any_value(total), 2) trips_kept_pct, min(trips) smallest_group
         FROM read_parquet('{path}') JOIN (SELECT category, "year", count(*) total FROM trips GROUP BY ALL) USING (category, "year") GROUP BY ALL ORDER BY 1 DESC, 2""")
    print(f"\nPublic table: {size / 2**20:.1f} MiB")


def sampling(con) -> None:
    """Same indicators on all trips and on a 25 % sample of each source file."""
    inside = "pickup_borough = 'Manhattan' AND dropoff_borough = 'Manhattan'"
    measures = f"""100.0 * count(*) FILTER (category = 'HVFHV' AND "year" = 2025) / count(*) FILTER ("year" = 2025) hvfhv_share_2025,
        median(speed_mph) FILTER (category = 'Yellow' AND "year" = 2025 AND {inside}) yellow_manhattan_mph_2025,
        median(amount_per_mile) FILTER (category = 'Yellow' AND "year" = 2025) yellow_usd_per_mile_2025,
        100.0 * count(*) FILTER (category = 'Yellow' AND "year" = 2025 AND is_airport_trip) / count(*) FILTER (category = 'Yellow' AND "year" = 2025) yellow_airport_pct_2025, count(*) trips"""
    con.execute(f"""CREATE TEMP TABLE compared AS SELECT 'all' scope, {measures} FROM trips UNION ALL SELECT 'sample', {measures} FROM trips WHERE {SAMPLE}""")
    for scope, where in (("all", "true"), ("sample", SAMPLE)):
        con.execute(f"""CREATE TEMP TABLE rare_{scope} AS SELECT count(*) combinations, 100.0 * count(*) FILTER (n < {K}) / count(*) below_pct
            FROM (SELECT count(*) n FROM trips WHERE {where} GROUP BY category, "year", {LEVELS['two zones, date and hour']})""")
    names = ["trips", "hvfhv_share_2025", "yellow_manhattan_mph_2025", "yellow_usd_per_mile_2025", "yellow_airport_pct_2025"]
    rows = [f"SELECT {i} position, '{n}' indicator, max({n}) FILTER (scope = 'all')::DOUBLE v_all, max({n}) FILTER (scope = 'sample')::DOUBLE v_sample FROM compared" for i, n in enumerate(names, 1)]
    rows += [f"SELECT {i} position, '{label}' indicator, a.{c}::DOUBLE, s.{c}::DOUBLE FROM rare_all a, rare_sample s"
             for i, (c, label) in enumerate({"combinations": "zone_pair_date_hour_combinations", "below_pct": f"combinations_below_{K}_pct"}.items(), len(rows) + 1)]
    save(con, "G4_sampling", f"SELECT indicator, round(v_all, 3) all_trips, round(v_sample, 3) sample_25_pct, round(100 * (v_sample / v_all - 1), 3) gap_pct FROM ({' UNION ALL '.join(rows)}) ORDER BY position")


def main() -> None:
    OUT.mkdir(exist_ok=True)
    con = connect()
    open_model(con)
    privacy(con)
    sampling(con)


if __name__ == "__main__":
    main()
