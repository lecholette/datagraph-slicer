# Codex & Multi-Agent Instructions (`datagraph-slicer`)

When working on SQL, `dbt` projects, warehouse `DDL.csv` schemas, Snowflake `CREATE SEMANTIC VIEW` definitions, or Cortex Analyst `.yaml` semantic models, always use `datagraph-slicer` before scanning raw files.

## 1. Fast Orientation & Bounded Context (`sync` + `route` / `slice`)

```bash
# 1. Index the warehouse / dbt workspace (<50ms):
datagraph-slicer sync .

# 2. Route a natural-language task or SQL question to candidate tables & XML slice:
datagraph-slicer route "<task description or SQL question>" --project-root .

# 3. Or slice specific tables/views/measures directly:
datagraph-slicer slice <anchor1> [<anchor2> ...] --format xml --max-tokens 2000
```

## 2. Lineage, Blast Radius & PR Governance (`flow`, `impact`, `delta`)

```bash
# Trace column-level lineage & WHERE filter divergences across CTEs:
datagraph-slicer flow <model_or_measure> --column <col> --direction backward
datagraph-slicer flow --metric <metric_name> --from <pipeline_a> --to <pipeline_b>

# Inspect downstream blast radius (dbt marts, Semantic Views, Cortex Agents, BI dashboards):
datagraph-slicer impact <table_or_column>

# Audit branch changes for metric formula/grain drift, cycles, or PII leaks:
datagraph-slicer delta --base origin/main --head HEAD --workspace . --fail-on breaking
```

## 3. Snowflake Semantic Views & Cortex Analyst YAML (`slice --purpose migration` + `validate`)

1. Before authoring or refactoring a Snowflake Semantic View or Cortex Analyst YAML from a legacy view or `dbt` mart, extract the migration slice:
   ```bash
   datagraph-slicer slice <legacy_view_or_mart> --purpose migration
   ```
2. Always run deterministic offline validation before finishing:
   ```bash
   datagraph-slicer validate path/to/semantic_view.sql --legacy-view path/to/legacy_view.sql
   datagraph-slicer validate path/to/cortex_model.yaml
   ```
