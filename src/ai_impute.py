"""F2 to F5: estimate the missing Yellow durations, and measure the error on known durations hidden on purpose.

Ground truth: 100,000 trips per year whose duration is known. They are drawn with a fixed seed and hidden from everything that is fitted.
Two situations: durations hidden at random, and durations of a whole operator hidden, as for Helix (operator 7), which has none.
The estimates go to a separate table, data/integrated/duration_estimates.parquet. The fact tables keep their NULL values.
"""

import csv
import os
from concurrent.futures import ProcessPoolExecutor

# The two years are independent and run side by side, each with half of the threads.
THREADS = max(1, (os.cpu_count() or 2) // 2)
os.environ.setdefault("OMP_NUM_THREADS", str(THREADS))

import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor

from audit import FILES, OUT, RAW, save
from transform import MODEL, connect, open_model

SEED = 42
TEST_ROWS = 100_000
TRAIN_ROWS = 500_000
MIN_REFERENCE = 30
BOOTSTRAP = 1000
PARAMS = {"loss": "absolute_error", "max_iter": 300, "learning_rate": 0.1, "early_stopping": False, "random_state": SEED}
FEATURES = ["miles", "fare_usd", "amount_ex_tip_usd", "clock", "iso_weekday", "flex", "usual_s", "usual_miles"]
# Simple estimates, from the crudest to the most informed.
BASELINES = {
    "median of the file": "all_s",
    "median between the two zones": "coalesce(usual_s, all_s)",
    "distance / median speed of the hour": "miles / hour_mph * 3600",
}
NAME = "gradient boosting"


def load(con, source: str, test_rows: int = TEST_ROWS) -> None:
    """Table t: trips with a known distance and fare. rank_known orders the known durations at random; the first test_rows are the test set."""
    con.execute(f"""CREATE OR REPLACE TEMP TABLE t AS
        SELECT source_file, source_row, operator_id, pickup_ts, pickup_zone_id pu, dropoff_zone_id dz, duration_s, miles, fare_usd, amount_ex_tip_usd,
               pickup_hour, pickup_hour + minute(pickup_ts) / 60 clock, isodow(pickup_ts) iso_weekday, isodow(pickup_ts) >= 6 weekend, payment_type = 0 flex,
               CASE WHEN duration_s IS NOT NULL THEN row_number() OVER (PARTITION BY duration_s IS NULL ORDER BY hash(source_row, {SEED}), source_row) END rank_known,
               coalesce(rank_known <= {test_rows}, false) is_test
        FROM {source} WHERE miles IS NOT NULL AND fare_usd > 0""")


def fit(con, keep: str = "true", train_rows: int = TRAIN_ROWS, **params) -> HistGradientBoostingRegressor:
    """Reference medians, then the model, from the known durations outside the test set that satisfy keep."""
    con.execute(f"CREATE OR REPLACE TEMP VIEW known AS FROM t WHERE duration_s IS NOT NULL AND NOT is_test AND {keep}")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE usual AS SELECT pu, dz, median(duration_s) usual_s, median(miles) usual_miles
                    FROM known GROUP BY ALL HAVING count(*) >= {MIN_REFERENCE}""")
    con.execute("CREATE OR REPLACE TEMP TABLE hourly AS SELECT weekend, pickup_hour, median(miles / (duration_s / 3600.0)) hour_mph FROM known GROUP BY ALL")
    con.execute("CREATE OR REPLACE TEMP TABLE overall AS SELECT median(duration_s) all_s FROM known")
    x, y, _ = table(con, f"(FROM known ORDER BY rank_known LIMIT {train_rows})")
    return HistGradientBoostingRegressor(**{**PARAMS, **params}).fit(x, np.log(y))


def table(con, source: str) -> tuple[np.ndarray, np.ndarray, dict]:
    """Features, durations in seconds and simple estimates of a relation, in source_row order."""
    data = con.execute(f"""SELECT duration_s, {', '.join(FEATURES)}, {', '.join(f'{sql} AS b{i}' for i, sql in enumerate(BASELINES.values()))}
        FROM {source} LEFT JOIN usual USING (pu, dz) LEFT JOIN hourly USING (weekend, pickup_hour) CROSS JOIN overall ORDER BY source_row""").fetchnumpy()
    columns = {k: np.ma.filled(v.astype(float), np.nan) for k, v in data.items()}
    return np.column_stack([columns[f] for f in FEATURES]), columns["duration_s"], {name: columns[f"b{i}"] for i, name in enumerate(BASELINES)}


def metrics(truth: np.ndarray, estimate: np.ndarray) -> list:
    """Mean and median absolute error and mean error in minutes, share of estimates within 20 % of the truth."""
    error = (estimate - truth) / 60
    return [round(float(v), 3) for v in (np.abs(error).mean(), np.median(np.abs(error)), error.mean(), 100 * (np.abs(estimate - truth) <= 0.2 * truth).mean())]


def interval(gain: np.ndarray) -> list:
    """95 % bootstrap interval of the mean gain, in minutes."""
    rng = np.random.default_rng(SEED)
    means = [gain[rng.integers(0, len(gain), len(gain))].mean() for _ in range(BOOTSTRAP)]
    return [round(float(v), 3) for v in np.quantile(means, [0.025, 0.975])]


def write(name: str, header: list, rows: list) -> None:
    with (OUT / f"{name}.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    print(f"\n== {name}\n{' | '.join(header)}")
    for row in rows:
        print(" | ".join(map(str, row)))


def evaluate(year: int) -> tuple[list, list, list]:
    """Performance rows, estimates of the test trips and estimates of the missing durations of one year."""
    con = connect()
    con.execute(f"SET memory_limit = '4GB'; SET threads = {THREADS}")
    load(con, f"read_parquet('{(MODEL / f'fact_yellow_{year}').as_posix()}.parquet')")
    # Metered trips only for the hidden operators: Helix has no Flex Fare trip.
    cases = [("hidden at random", "true", "true")] + [(f"operator {o} never seen", f"operator_id <> '{o}'", f"operator_id = '{o}' AND NOT flex") for o in ("1", "2")]
    performance, seen = [], {}
    for case, keep, tested in cases:
        model = fit(con, keep)
        x, truth, estimates = table(con, f"(FROM t WHERE is_test AND {tested})")
        estimates[NAME] = np.exp(model.predict(x))
        best = min(BASELINES, key=lambda b: np.abs(estimates[b] - truth).mean())
        gain = interval((np.abs(estimates[best] - truth) - np.abs(estimates[NAME] - truth)) / 60)
        for name, estimate in estimates.items():
            performance.append([year, case, len(truth), name, *metrics(truth, estimate), *(gain if name == NAME else ("", ""))])
        if case == "hidden at random":
            rows = [r for r, in con.execute("SELECT source_row FROM t WHERE is_test ORDER BY source_row").fetchall()]
            test_estimates = [[year] * len(rows), rows, estimates[NAME].tolist(), estimates[best].tolist()]
            for _, _, other in cases[1:]:
                x, truth, _ = table(con, f"(FROM t WHERE is_test AND {other})")
                seen[other] = metrics(truth, np.exp(model.predict(x)))
            x, _, _ = table(con, "(FROM t WHERE duration_s IS NULL)")
            keys = con.execute("SELECT source_file, source_row FROM t WHERE duration_s IS NULL ORDER BY source_row").fetchall()
            missing_estimates = [[k[0] for k in keys], [k[1] for k in keys], np.exp(model.predict(x)).round().astype(int).tolist()]
        else:
            performance.append([year, case, len(truth), f"{NAME}, operator seen", *seen[tested], "", ""])
    return performance, test_estimates, missing_estimates


def main() -> None:
    years = [y for cat, y in FILES if cat == "yellow"]
    with ProcessPoolExecutor(len(years)) as pool:
        results = list(pool.map(evaluate, years))
    con = connect()
    open_model(con)
    con.execute("CREATE TEMP TABLE tested (y INT, test_row BIGINT, model_s DOUBLE, baseline_s DOUBLE)")
    con.execute("CREATE TEMP TABLE estimates (source_file VARCHAR, source_row BIGINT, duration_s_estimate INT)")
    for _, test_estimates, missing_estimates in results:
        con.execute("INSERT INTO tested SELECT unnest(?::INT[]), unnest(?::BIGINT[]), unnest(?::DOUBLE[]), unnest(?::DOUBLE[])", test_estimates)
        con.execute("INSERT INTO estimates SELECT unnest(?::VARCHAR[]), unnest(?::BIGINT[]), unnest(?::INT[])", missing_estimates)
    write("F4_performance", ["year", "situation", "trips", "method", "mae_min", "median_error_min", "bias_min", "within_20_pct", "gain_low_95", "gain_high_95"], [row for r in results for row in r[0]])

    # The rate code is not in the model. It only serves here to explain the errors.
    con.execute("CREATE TEMP TABLE rate_codes AS " + " UNION ALL ".join(
        f"SELECT '{FILES['yellow', y]}' source_file, file_row_number source_row, RatecodeID::INT rate_code FROM read_parquet('{(RAW / FILES['yellow', y]).as_posix()}', file_row_number = true)" for y in years))
    con.execute("""CREATE TEMP VIEW tests AS SELECT *, (model_s - duration_s) / 60 error_min, (baseline_s - duration_s) / 60 baseline_error_min
                   FROM tested JOIN trips ON category = 'Yellow' AND "year" = y AND trips.source_row = test_row
                   JOIN rate_codes USING (source_file, source_row) JOIN dim_operator USING (operator_id, category)""")
    segments = {"operator": "operator_name", "rate_code": "CASE WHEN rate_code IS NULL THEN 'missing' WHEN rate_code = 99 THEN '99 (unknown)' ELSE 'known' END",
                "payment": "CASE WHEN payment_type = 0 THEN 'Flex Fare' ELSE 'metered' END", "zones": "CASE WHEN is_airport_trip THEN 'airport' ELSE 'other' END",
                "distance": "CASE WHEN miles < 1 THEN '0-1 mile' WHEN miles < 3 THEN '1-3 miles' WHEN miles < 10 THEN '3-10 miles' ELSE '10 miles and more' END",
                "true_duration": "CASE WHEN duration_s < 300 THEN 'less than 5 min' WHEN duration_s < 3600 THEN '5 to 60 min' ELSE '60 min and more' END"}
    save(con, "F4_by_segment", " UNION ALL ".join(f"""
        SELECT '{k}' segment, {sql} "value", y AS "year", count(*) trips, round(avg(abs(error_min)), 3) mae_model_min, round(avg(abs(baseline_error_min)), 3) mae_baseline_min,
               round(avg(error_min), 3) bias_model_min FROM tests GROUP BY ALL""" for k, sql in segments.items()) + " ORDER BY 1, 2, 3")
    save(con, "F5_errors", """
        SELECT y AS "year", operator_name, payment_label, rate_code, pickup_ts, p.zone_name pickup_zone, z.zone_name dropoff_zone, miles, fare_usd, round(duration_s / 60, 1) true_min, round(model_s / 60, 1) model_min,
               round(baseline_s / 60, 1) baseline_min, round(speed_mph, 1) true_mph, source_file, test_row source_row
        FROM tests JOIN dim_zone p ON p.zone_id = pickup_zone_id JOIN dim_zone z ON z.zone_id = dropoff_zone_id JOIN dim_payment USING (payment_type)
        QUALIFY row_number() OVER (PARTITION BY y ORDER BY abs(error_min) DESC, test_row) <= 50 ORDER BY 1, abs(error_min) DESC, test_row""")

    con.execute(f"COPY (FROM estimates ORDER BY source_file, source_row) TO '{(MODEL / 'duration_estimates').as_posix()}.parquet' (FORMAT parquet)")
    # No truth here: the speed implied by the estimates is compared with the speed of the trips whose duration is known.
    save(con, "F4_estimates", """
        WITH f AS (SELECT "year" y, CASE WHEN operator_id = '7' THEN 'Helix' ELSE 'other operators' END operators, duration_s, miles, duration_s_estimate est
                   FROM fact LEFT JOIN estimates USING (source_file, source_row) WHERE category = 'Yellow')
        SELECT y AS "year", operators, count(*) trips, count(*) FILTER (duration_s IS NULL) missing, count(est) estimated, round(median(est) / 60, 1) median_estimate_min, round(median(duration_s) / 60, 1) median_known_min,
               round(median(miles / (est / 3600.0)), 2) median_estimate_mph, round(median(miles / (duration_s / 3600.0)), 2) median_known_mph, count(*) FILTER (miles / (est / 3600.0) > 65) above_65_mph
        FROM f GROUP BY ALL ORDER BY 1, 2""")


if __name__ == "__main__":
    main()
