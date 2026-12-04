"""Retention reporting services."""

from app.repositories import cohort_repo


def nrr_summary(conn, month_end_date):
    rows = cohort_repo.fetch_nrr_cohort(conn, month_end_date)
    return {r["customer_segment"]: r["p2_arr_usd"] / r["p1_arr_usd"] for r in rows if r["p1_arr_usd"]}
