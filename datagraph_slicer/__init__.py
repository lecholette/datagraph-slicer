# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""datagraph-slicer: Static data warehouse, dbt, and Snowflake Semantic View graph slicer."""

import sys

if sys.version_info < (3, 12):
    raise ImportError(
        f"datagraph-slicer requires Python 3.12+, found {sys.version.split()[0]}"
    )

__version__ = "0.1.0"

from .delta import compute_data_delta
from .flow import trace_flow
from .impact import compute_impact
from .ingestor import (
    AmbiguousAnchorError,
    AnchorNotFoundError,
    DataGraphError,
    InvalidBudgetError,
    StaleSnapshotError,
)
from .slicer import build_data_map, route_data_prompt, slice_semantic_context
from .store import DataGraphStore

__all__ = [
    "__version__",
    "AmbiguousAnchorError",
    "AnchorNotFoundError",
    "DataGraphError",
    "DataGraphStore",
    "InvalidBudgetError",
    "StaleSnapshotError",
    "build_data_map",
    "compute_data_delta",
    "compute_impact",
    "route_data_prompt",
    "slice_semantic_context",
    "trace_flow",
]
