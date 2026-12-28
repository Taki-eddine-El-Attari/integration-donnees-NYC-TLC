"""E5: the six analytical questions of A4 on the integrated model. One CSV per question in results/.

Means are per weekday or per day type, never monthly totals: March 2022 and March 2025 do not contain the same weekdays.
Medians are used for speed and price. Trips with an unknown zone (264) are left out of Q3, Q4 and Q6.
"""

from audit import save
from transform import connect, open_model

QUESTIONS = {
    # Mean of the seven weekday means, so that both months weigh each weekday equally.
    "E5_Q1_market_share": """
        WITH per_day AS (SELECT category, "year", iso_weekday, pickup_date, count(*) n FROM trips GROUP BY ALL),
        per_weekday AS (SELECT category, "year", iso_weekday, avg(n) n FROM per_day GROUP BY ALL),
        m AS (SELECT category, "year", avg(n) trips FROM per_weekday GROUP BY ALL)
        SELECT category, "year", round(trips)::BIGINT mean_trips_per_day, round(100.0 * trips / sum(trips) OVER (PARTITION BY "year"), 2) share_pct,
               round(100.0 * (trips / lag(trips) OVER (PARTITION BY category ORDER BY "year") - 1), 2) change_pct
        FROM m ORDER BY 1 DESC, 2""",
    # Flex Fare (payment type 0) = Yellow trips booked in an app at an upfront price. Their growth hides the change in metered trips.
    "E5_Q1_yellow_by_booking": """
        SELECT "year", CASE payment_type WHEN 0 THEN 'Flex Fare' ELSE 'metered' END booking, round(count(*) / 31)::BIGINT trips_per_day,
               round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY "year"), 2) share_pct, round(median(miles), 2) median_miles,
               round(median(amount_per_mile) FILTER (miles >= 1 AND miles < 2), 2) usd_per_mile_1_to_2_miles,
               round(median(speed_mph) FILTER (pickup_borough = 'Manhattan' AND dropoff_borough = 'Manhattan'), 2) mph_manhattan,
               round(100.0 * count(*) FILTER (is_airport_trip AND geo_confidence <> 'low') / count(*) FILTER (geo_confidence <> 'low'), 2) airport_pct
        FROM trips WHERE category = 'Yellow' GROUP BY "year", booking ORDER BY 1, 2""",
    # The clock change day has no hour 2: it does not count in the mean of that hour.
    "E5_Q2_hourly_demand": """
        WITH days AS (SELECT "year", is_weekend, h pickup_hour, count(*) FILTER (NOT (is_clock_change AND h = 2)) AS days
                      FROM dim_date, range(24) t(h) GROUP BY ALL),
        n AS (SELECT category, "year", is_weekend, pickup_hour, count(*) n FROM trips GROUP BY ALL)
        SELECT category, "year", CASE WHEN is_weekend THEN 'weekend' ELSE 'weekday' END day_type, pickup_hour, round(n / days)::BIGINT mean_trips,
               rank() OVER (PARTITION BY category, "year", is_weekend ORDER BY n / days DESC) AS "rank"
        FROM n JOIN days USING ("year", is_weekend, pickup_hour) ORDER BY 1 DESC, 2, 3, 4""",
    "E5_Q3_borough_flows": """
        WITH n AS (SELECT category, "year", pickup_borough, dropoff_borough, count(*) trips FROM trips WHERE geo_confidence <> 'low' GROUP BY ALL),
        r AS (SELECT *, round(100.0 * trips / sum(trips) OVER (PARTITION BY category, "year"), 2) share_pct,
                     row_number() OVER (PARTITION BY category, "year" ORDER BY trips DESC, pickup_borough, dropoff_borough) AS "rank" FROM n)
        FROM r WHERE "rank" <= 10 ORDER BY category DESC, "year", "rank" """,
    "E5_Q4_manhattan_speed": """
        SELECT category, coalesce(pickup_hour::VARCHAR, 'all') pickup_hour, round(median(speed_mph) FILTER ("year" = 2022), 2) mph_2022,
               round(median(speed_mph) FILTER ("year" = 2025), 2) mph_2025, round(100 * (mph_2025 / mph_2022 - 1), 1) change_pct,
               count(speed_mph) FILTER ("year" = 2022) trips_2022, count(speed_mph) FILTER ("year" = 2025) trips_2025
        FROM trips WHERE pickup_borough = 'Manhattan' AND dropoff_borough = 'Manhattan'
        GROUP BY GROUPING SETS ((category, trips.pickup_hour), (category)) ORDER BY 1 DESC, trips.pickup_hour NULLS LAST""",
    "E5_Q5_amount_per_mile": """
        WITH t AS (SELECT category, "year", amount_per_mile, amount_ex_tip_usd, miles,
                          CASE WHEN miles < 1 THEN '1: < 1' WHEN miles < 2 THEN '2: 1 to 2' WHEN miles < 5 THEN '3: 2 to 5'
                               WHEN miles < 10 THEN '4: 5 to 10' ELSE '5: 10 or more' END distance_class FROM trips WHERE amount_per_mile IS NOT NULL)
        SELECT category, coalesce(distance_class, 'all') miles_class, round(median(amount_per_mile) FILTER ("year" = 2022), 2) usd_per_mile_2022,
               round(median(amount_per_mile) FILTER ("year" = 2025), 2) usd_per_mile_2025, round(100 * (usd_per_mile_2025 / usd_per_mile_2022 - 1), 1) change_pct,
               round(median(amount_ex_tip_usd) FILTER ("year" = 2025), 2) usd_per_trip_2025, round(median(miles) FILTER ("year" = 2025), 2) miles_2025,
               count(*) FILTER ("year" = 2022) trips_2022, count(*) FILTER ("year" = 2025) trips_2025
        FROM t GROUP BY GROUPING SETS ((category, distance_class), (category)) ORDER BY 1 DESC, 2""",
    "E5_Q6_airport_share": """
        SELECT category, "year", round(100.0 * count(*) FILTER (p.is_airport) / count(*), 2) pickup_pct, round(100.0 * count(*) FILTER (z.is_airport) / count(*), 2) dropoff_pct,
               round(100.0 * count(*) FILTER (is_airport_trip) / count(*), 2) either_pct,
               round(100.0 * count(*) FILTER (pickup_zone_id = 132) / count(*), 2) pickup_jfk_pct, round(100.0 * count(*) FILTER (pickup_zone_id = 138) / count(*), 2) pickup_lga_pct,
               round(100.0 * count(*) FILTER (dropoff_zone_id = 1) / count(*), 2) dropoff_ewr_pct, count(*) FILTER (is_airport_trip) airport_trips
        FROM trips t JOIN dim_zone p ON p.zone_id = pickup_zone_id JOIN dim_zone z ON z.zone_id = dropoff_zone_id
        WHERE t.geo_confidence <> 'low' GROUP BY category, "year" ORDER BY 1 DESC, 2""",
}


def main() -> None:
    con = connect()
    open_model(con)
    for name, sql in QUESTIONS.items():
        save(con, name, sql)


if __name__ == "__main__":
    main()
