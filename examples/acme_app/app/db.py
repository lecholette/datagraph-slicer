"""Thin warehouse connection helper."""

from typing import Any, Sequence


def run_query(conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cur = conn.cursor()
    cur.execute(sql, params)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]
