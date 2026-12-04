"""Generic mart rollups used by the month-end close screens."""

from app.db import run_query


def fetch_rollup(conn, schema, table, month):
    sql = f"SELECT SUM(revenue_usd) AS revenue_usd FROM {schema}.{table} WHERE recognition_date >= %s"
    return run_query(conn, sql, (month,))
