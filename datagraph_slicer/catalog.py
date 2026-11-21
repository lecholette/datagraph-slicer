"""Explicit, point-in-time physical schemas for offline validation."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
from typing import Any

from .ingestor import DataGraphError

_IDENTIFIER = re.compile(r"^[A-Z_][A-Z0-9_$]*$")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def load_schema_catalog(path: str | Path, *, allow_stale: bool = False) -> dict[str, Any]:
    """Read an explicitly complete snapshot; never infer or leaf-match identities."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    except (OSError, ValueError) as exc:
        raise DataGraphError(f"Cannot read schema catalog: {exc}") from exc
    if not isinstance(data, dict) or data.get("schema_version") != 1 or data.get("complete") is not True:
        raise DataGraphError("Schema catalog must have schema_version 1 and explicitly declare complete: true.")
    source, stamp, relations = data.get("source"), data.get("captured_at"), data.get("relations")
    if not isinstance(source, str) or not source.strip() or not isinstance(stamp, str) or not isinstance(relations, dict) or not relations:
        raise DataGraphError("Schema catalog requires a source, captured_at timestamp, and nonempty relations mapping.")
    try:
        captured = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if captured.tzinfo is None:
            raise ValueError("timezone required")
        captured = captured.astimezone(timezone.utc)
    except ValueError as exc:
        raise DataGraphError(f"Invalid schema catalog timestamp: {exc}") from exc
    age = datetime.now(timezone.utc) - captured
    if age < -timedelta(minutes=5):
        raise DataGraphError("Schema catalog timestamp is in the future.")
    stale = age > timedelta(hours=24)
    if stale and not allow_stale:
        raise DataGraphError("Schema catalog is over 24 hours old; refresh it or explicitly use --allow-stale-catalog.")
    for relation, columns in relations.items():
        parts = relation.split(".") if isinstance(relation, str) else []
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(p) for p in parts):
            raise DataGraphError(f"Catalog relation must be an uppercase unquoted DATABASE.SCHEMA.NAME: {relation!r}")
        if not isinstance(columns, list) or not columns or any(not isinstance(c, str) or not _IDENTIFIER.fullmatch(c) for c in columns) or len(set(columns)) != len(columns):
            raise DataGraphError(f"Catalog relation {relation} requires a nonempty list of unique uppercase unquoted column names.")
    return {"source": source, "captured_at": stamp, "stale": stale, "relations": relations}


def validate_target_identifier(value: str) -> str:
    result = value.upper()
    if not _IDENTIFIER.fullmatch(result):
        raise DataGraphError(f"Expected an unquoted Snowflake identifier, got {value!r}")
    return result
