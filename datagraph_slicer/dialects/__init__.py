# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Dialect registry and detection for datagraph-slicer."""

from __future__ import annotations

import re

SUPPORTED_DIALECTS = ("auto", "snowflake", "mysql")

_MYSQL_HINT_RE = re.compile(
    r"`[A-Za-z0-9_]+`|\bENGINE\s*=|\bAUTO_INCREMENT\b|\btinyint\s*\(\s*1\s*\)|\bUNSIGNED\b|\bENUM\s*\(",
    re.IGNORECASE,
)


def detect_sql_dialect(raw_sql: str, *, default: str = "snowflake") -> str:
    if _MYSQL_HINT_RE.search(raw_sql):
        return "mysql"
    return default
