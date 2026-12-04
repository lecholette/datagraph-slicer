"""HTTP handlers (framework glue omitted)."""

from app.auth import can_view_customer, require_finance, require_user
from app.services import retention_service, revenue_service


def get_stream_revenue(request, conn):
    require_finance(request)
    return revenue_service.stream_revenue_report(conn, request["start"], request["end"])


def get_customer_statement(request, conn):
    require_user(request)
    if not can_view_customer(request, request["customer_id"]):
        raise PermissionError("not allowed to view this customer")
    return revenue_service.customer_statement(conn, request["customer_id"])


def get_booking_trend(request, conn):
    require_finance(request)
    return {"revenue": revenue_service.booking_revenue_trend(conn, request["month"])}


def get_executive_dashboard(request, conn):
    require_finance(request)
    streams = revenue_service.stream_revenue_report(conn, request["start"], request["end"])
    trend = revenue_service.booking_revenue_trend(conn, request["month"])
    return {"streams": streams, "booking_revenue": trend}


def get_close_rollup(request, conn):
    require_finance(request)
    return revenue_service.close_rollup(conn, request.get("kind", "subscription"), request["month"])


def get_nrr(request, conn):
    require_finance(request)
    return retention_service.nrr_summary(conn, request["month_end"])


def get_health(request, conn):
    return {"status": "ok"}
