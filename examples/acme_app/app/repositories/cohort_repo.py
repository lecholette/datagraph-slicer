"""Queries against the ARR cohort mart."""

from app.db import run_query


def fetch_nrr_cohort(conn, month_end_date):
    sql = """
        SELECT customer_segment,
               SUM(p2_arr_usd) AS p2_arr_usd,
               SUM(p1_arr_usd) AS p1_arr_usd
        FROM marts.base_nrr_cohorts
        WHERE month_end_date = %s
        GROUP BY customer_segment
    """
    return run_query(conn, sql, (month_end_date,))
