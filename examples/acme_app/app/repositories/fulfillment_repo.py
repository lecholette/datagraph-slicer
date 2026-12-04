"""Queries against the order fulfillment revenue mart."""

from app.db import run_query


def fetch_fulfillment_by_month(conn, recognition_month):
    sql = """
        SELECT booking_id, customer_segment, revenue_stream, revenue_usd
        FROM marts.fact_order_fulfillment_revenue
        WHERE recognition_month = %s
    """
    return run_query(conn, sql, (recognition_month,))
