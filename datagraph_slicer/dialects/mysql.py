# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""MySQL/OLTP DDL parser: CREATE TABLE, INDEX/UNIQUE KEY, FOREIGN KEY actions, and ALTER TABLE replay."""

from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Any

_CREATE_TABLE_RE = re.compile(
    r"\bCREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_.`\"']+)\s*\(",
    re.IGNORECASE,
)

_ALTER_TABLE_RE = re.compile(
    r"\bALTER\s+TABLE\s+([A-Za-z0-9_.`\"']+)\s+(.*?);",
    re.IGNORECASE | re.DOTALL,
)

_CREATE_INDEX_RE = re.compile(
    r"\bCREATE\s+(UNIQUE\s+)?(?:FULLTEXT\s+|SPATIAL\s+)?INDEX\s+([A-Za-z0-9_`\"']+)\s+ON\s+([A-Za-z0-9_.`\"']+)\s*\(([^)]+)\)",
    re.IGNORECASE,
)


@dataclass
class MysqlColumn:
    name: str
    data_type: str
    nullable: bool = True
    is_tinyint_bool: bool = False


@dataclass
class MysqlIndex:
    name: str
    columns: list[str]
    unique: bool = False


@dataclass
class MysqlForeignKey:
    fk_columns: list[str]
    parent_table: str
    pk_columns: list[str]
    on_delete: str = ""
    on_update: str = ""
    is_self_reference: bool = False


@dataclass
class MysqlTableState:
    name: str
    qualified_name: str
    file_path: str
    columns: dict[str, MysqlColumn] = field(default_factory=dict)
    primary_key: list[str] = field(default_factory=list)
    indexes: list[MysqlIndex] = field(default_factory=list)
    foreign_keys: list[MysqlForeignKey] = field(default_factory=list)
    sql_text: str = ""


def _clean_ident(raw: str) -> str:
    return raw.strip().strip('"`\'').replace("`", "")


def _split_top_level_commas(text: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    quote = ""
    i = 0
    while i < len(text):
        ch = text[i]
        if quote:
            buf.append(ch)
            if ch == "\\" and i + 1 < len(text):
                i += 1
                buf.append(text[i])
            elif ch == quote:
                quote = ""
        else:
            if ch in ("'", '"', "`"):
                quote = ch
                buf.append(ch)
            elif ch == "(":
                depth += 1
                buf.append(ch)
            elif ch == ")":
                depth = max(0, depth - 1)
                buf.append(ch)
            elif ch == "," and depth == 0:
                parts.append("".join(buf))
                buf = []
                i += 1
                continue
            else:
                buf.append(ch)
        i += 1
    if buf:
        parts.append("".join(buf))
    return parts


def _parse_col_list(raw_cols: str) -> list[str]:
    out: list[str] = []
    for c in raw_cols.split(","):
        # Strip MySQL prefix length like col(191) and ASC/DESC
        c_no_len = re.sub(r"\(\s*\d+\s*\)", "", c)
        c_clean = re.sub(r"\b(?:ASC|DESC)\b", "", c_no_len, flags=re.IGNORECASE)
        ident = _clean_ident(c_clean)
        if ident and ident not in out:
            out.append(ident)
    return out


def _extract_balanced_body(sql: str, open_end: int) -> tuple[str, int]:
    depth = 1
    in_quote = ""
    i = open_end
    while i < len(sql) and depth > 0:
        ch = sql[i]
        if in_quote:
            if ch == "\\" and i + 1 < len(sql):
                i += 2
                continue
            if ch == in_quote:
                in_quote = ""
        else:
            if ch in ("'", '"', "`"):
                in_quote = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    break
        i += 1
    return sql[open_end:i], i


def _parse_fk_actions(clause: str) -> tuple[str, str]:
    on_del = ""
    on_upd = ""
    if m := re.search(r"\bON\s+DELETE\s+(CASCADE|SET\s+NULL|RESTRICT|NO\s+ACTION|SET\s+DEFAULT)\b", clause, re.IGNORECASE):
        on_del = " ".join(m.group(1).upper().split())
    if m := re.search(r"\bON\s+UPDATE\s+(CASCADE|SET\s+NULL|RESTRICT|NO\s+ACTION|SET\s+DEFAULT)\b", clause, re.IGNORECASE):
        on_upd = " ".join(m.group(1).upper().split())
    return on_del, on_upd


def apply_mysql_ddl_to_tables(
    rel_path: str,
    raw_sql: str,
    tables: dict[str, MysqlTableState],
    *,
    default_schema: str = "mysql_db",
) -> None:
    """Parse MySQL CREATE TABLE, CREATE INDEX, and ALTER TABLE statements into `tables`."""
    # 1. CREATE TABLE
    for m_hdr in _CREATE_TABLE_RE.finditer(raw_sql):
        full_name = _clean_ident(m_hdr.group(1))
        short_name = full_name.split(".")[-1]
        qual_name = full_name
        body, end_idx = _extract_balanced_body(raw_sql, m_hdr.end())
        stmt_sql = raw_sql[m_hdr.start() : min(len(raw_sql), end_idx + 2)].strip()

        tbl = MysqlTableState(
            name=short_name,
            qualified_name=qual_name,
            file_path=rel_path,
            sql_text=stmt_sql,
        )

        for item in _split_top_level_commas(body):
            clean = " ".join(item.strip().split())
            if not clean:
                continue

            if m_pk := re.match(
                r"^(?:CONSTRAINT\s+[A-Za-z0-9_`\"']+\s+)?PRIMARY\s+KEY\s*\(([^)]+)\)",
                clean,
                re.IGNORECASE,
            ):
                for c in _parse_col_list(m_pk.group(1)):
                    if c not in tbl.primary_key:
                        tbl.primary_key.append(c)
                continue

            if m_fk := re.match(
                r"^(?:CONSTRAINT\s+[A-Za-z0-9_`\"']+\s+)?FOREIGN\s+KEY\s*(?:[A-Za-z0-9_`\"']+\s*)?\(([^)]+)\)\s*REFERENCES\s+([A-Za-z0-9_.`\"']+)\s*\(([^)]+)\)(.*)$",
                clean,
                re.IGNORECASE,
            ):
                fk_cols = _parse_col_list(m_fk.group(1))
                parent = _clean_ident(m_fk.group(2)).split(".")[-1]
                pk_cols = _parse_col_list(m_fk.group(3))
                on_del, on_upd = _parse_fk_actions(m_fk.group(4))
                tbl.foreign_keys.append(
                    MysqlForeignKey(
                        fk_columns=fk_cols,
                        parent_table=parent,
                        pk_columns=pk_cols,
                        on_delete=on_del,
                        on_update=on_upd,
                        is_self_reference=(parent.lower() == short_name.lower()),
                    )
                )
                continue

            if m_idx := re.match(
                r"^(?:CONSTRAINT\s+[A-Za-z0-9_`\"']+\s+)?(UNIQUE\s+)?(?:KEY|INDEX)\s*(?:([A-Za-z0-9_`\"']+)\s*)?\(([^)]+)\)",
                clean,
                re.IGNORECASE,
            ):
                is_unique = bool(m_idx.group(1))
                idx_cols = _parse_col_list(m_idx.group(3))
                idx_name = _clean_ident(m_idx.group(2)) if m_idx.group(2) else f"idx_{'_'.join(idx_cols)}"
                tbl.indexes.append(MysqlIndex(name=idx_name, columns=idx_cols, unique=is_unique))
                continue

            if re.match(r"^(?:CONSTRAINT|CHECK|FULLTEXT|SPATIAL)\b", clean, re.IGNORECASE):
                continue

            if m_col := re.match(r"^([A-Za-z0-9_`\"']+)\s+(.+)$", clean):
                c_name = _clean_ident(m_col.group(1))
                rest = m_col.group(2)
                c_type = rest.split()[0].lower() if rest.split() else ""
                # Preserve parameterized types like varchar(120) or tinyint(1)
                if m_t := re.match(r"^([A-Za-z0-9_]+(?:\s*\([^)]+\))?)", rest, re.IGNORECASE):
                    c_type = m_t.group(1).lower().replace(" ", "")
                nullable = not bool(re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE))
                if re.search(r"\bPRIMARY\s+KEY\b", rest, re.IGNORECASE) and c_name not in tbl.primary_key:
                    tbl.primary_key.append(c_name)
                    nullable = False
                if re.search(r"\bUNIQUE(?:\s+KEY)?\b", rest, re.IGNORECASE):
                    tbl.indexes.append(MysqlIndex(name=f"uq_{c_name}", columns=[c_name], unique=True))
                tbl.columns[c_name] = MysqlColumn(
                    name=c_name,
                    data_type=c_type,
                    nullable=nullable,
                    is_tinyint_bool="tinyint(1)" in c_type,
                )

        tables[short_name.lower()] = tbl

    # 2. Standalone CREATE [UNIQUE] INDEX
    for m_ci in _CREATE_INDEX_RE.finditer(raw_sql):
        is_unique = bool(m_ci.group(1))
        idx_name = _clean_ident(m_ci.group(2))
        tbl_key = _clean_ident(m_ci.group(3)).split(".")[-1].lower()
        idx_cols = _parse_col_list(m_ci.group(4))
        if tbl_key in tables and idx_cols:
            tables[tbl_key].indexes.append(MysqlIndex(name=idx_name, columns=idx_cols, unique=is_unique))

    # 3. ALTER TABLE replay
    for m_alt in _ALTER_TABLE_RE.finditer(raw_sql):
        tbl_key = _clean_ident(m_alt.group(1)).split(".")[-1].lower()
        if tbl_key not in tables:
            continue
        tbl = tables[tbl_key]
        for clause in _split_top_level_commas(m_alt.group(2)):
            c_clean = " ".join(clause.strip().split())
            if not c_clean:
                continue
            if m_add_fk := re.match(
                r"^ADD\s+(?:CONSTRAINT\s+[A-Za-z0-9_`\"']+\s+)?FOREIGN\s+KEY\s*(?:[A-Za-z0-9_`\"']+\s*)?\(([^)]+)\)\s*REFERENCES\s+([A-Za-z0-9_.`\"']+)\s*\(([^)]+)\)(.*)$",
                c_clean,
                re.IGNORECASE,
            ):
                fk_cols = _parse_col_list(m_add_fk.group(1))
                parent = _clean_ident(m_add_fk.group(2)).split(".")[-1]
                pk_cols = _parse_col_list(m_add_fk.group(3))
                on_del, on_upd = _parse_fk_actions(m_add_fk.group(4))
                tbl.foreign_keys.append(
                    MysqlForeignKey(
                        fk_columns=fk_cols,
                        parent_table=parent,
                        pk_columns=pk_cols,
                        on_delete=on_del,
                        on_update=on_upd,
                        is_self_reference=(parent.lower() == tbl.name.lower()),
                    )
                )
            elif m_add_idx := re.match(
                r"^ADD\s+(UNIQUE\s+)?(?:INDEX|KEY)\s*(?:([A-Za-z0-9_`\"']+)\s*)?\(([^)]+)\)",
                c_clean,
                re.IGNORECASE,
            ):
                is_unique = bool(m_add_idx.group(1))
                idx_cols = _parse_col_list(m_add_idx.group(3))
                idx_name = _clean_ident(m_add_idx.group(2)) if m_add_idx.group(2) else f"idx_{'_'.join(idx_cols)}"
                tbl.indexes.append(MysqlIndex(name=idx_name, columns=idx_cols, unique=is_unique))
            elif m_drop_col := re.match(r"^DROP\s+(?:COLUMN\s+)?([A-Za-z0-9_`\"']+)$", c_clean, re.IGNORECASE):
                col_name = _clean_ident(m_drop_col.group(1))
                for k in list(tbl.columns):
                    if k.lower() == col_name.lower():
                        del tbl.columns[k]
            elif m_add_col := re.match(r"^ADD\s+(?:COLUMN\s+)?([A-Za-z0-9_`\"']+)\s+(.+)$", c_clean, re.IGNORECASE):
                col_name = _clean_ident(m_add_col.group(1))
                rest = m_add_col.group(2)
                c_type = rest.split()[0].lower() if rest.split() else ""
                if m_t := re.match(r"^([A-Za-z0-9_]+(?:\s*\([^)]+\))?)", rest, re.IGNORECASE):
                    c_type = m_t.group(1).lower().replace(" ", "")
                nullable = not bool(re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE))
                tbl.columns[col_name] = MysqlColumn(
                    name=col_name,
                    data_type=c_type,
                    nullable=nullable,
                    is_tinyint_bool="tinyint(1)" in c_type,
                )
            elif m_mod := re.match(r"^MODIFY\s+(?:COLUMN\s+)?([A-Za-z0-9_`\"']+)\s+(.+)$", c_clean, re.IGNORECASE):
                col_name = _clean_ident(m_mod.group(1))
                rest = m_mod.group(2)
                c_type = rest.split()[0].lower() if rest.split() else ""
                if m_t := re.match(r"^([A-Za-z0-9_]+(?:\s*\([^)]+\))?)", rest, re.IGNORECASE):
                    c_type = m_t.group(1).lower().replace(" ", "")
                nullable = not bool(re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE))
                tbl.columns[col_name] = MysqlColumn(
                    name=col_name,
                    data_type=c_type,
                    nullable=nullable,
                    is_tinyint_bool="tinyint(1)" in c_type,
                )


def find_unindexed_foreign_keys(tbl: MysqlTableState) -> list[MysqlForeignKey]:
    """Return FKs whose leading column(s) lack a supporting PK or INDEX prefix."""
    prefixes: list[list[str]] = []
    if tbl.primary_key:
        prefixes.append([c.lower() for c in tbl.primary_key])
    for idx in tbl.indexes:
        if idx.columns:
            prefixes.append([c.lower() for c in idx.columns])

    unindexed: list[MysqlForeignKey] = []
    for fk in tbl.foreign_keys:
        fk_low = [c.lower() for c in fk.fk_columns]
        if not fk_low:
            continue
        covered = any(len(p) >= len(fk_low) and p[: len(fk_low)] == fk_low for p in prefixes)
        if not covered:
            unindexed.append(fk)
    return unindexed
