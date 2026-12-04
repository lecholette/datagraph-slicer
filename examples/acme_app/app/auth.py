"""Request authentication and authorization.

Identity and roles come only from `request["auth"]`: verified token claims that the
auth middleware sets after checking the signature. Client parameters live elsewhere on
the request and are never trusted for access decisions.
"""


def _claims(request) -> dict:
    return request.get("auth") or {}


def require_user(request) -> str:
    user = _claims(request).get("sub")
    if not user:
        raise PermissionError("login required")
    return user


def can_view_customer(request, customer_id) -> bool:
    """A customer sees only their own data; finance staff see everyone."""
    claims = _claims(request)
    return claims.get("role") == "finance" or claims.get("customer_id") == customer_id


def require_finance(request) -> str:
    """Cross-customer aggregates are finance-only."""
    user = require_user(request)
    if _claims(request).get("role") != "finance":
        raise PermissionError("finance role required")
    return user
