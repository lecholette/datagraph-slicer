---
name: datagraph-slicer
description: Static data warehouse, MySQL/Snowflake DDL, dbt, and Snowflake Semantic View graph slicer (sync, slice, scaffold, validate, flow, impact, delta, map, route). Use for localizing dbt models, migrating physical schemas and legacy reporting views to Snowflake Semantic Views and Cortex Analyst YAML, validating compiler rules (SV_*), tracing column lineage, and emitting bounded <semantic_slice> and <migration_slice> XML contexts.
---

# datagraph-slicer

Use `datagraph-slicer` to query the pre-indexed SQLite warehouse graph (`.datagraph/graph.sqlite`) instead of grepping or reading dozens of dbt SQL or DDL files.

## Core Commands

1. **Localize a task prompt (`<25ms`)**:
   ```bash
   datagraph-slicer route --prompt "<task description>"
   ```
2. **Slice a dbt model, table, view, or metric (shows file path, columns, expressions, and 2-hop upstream models + columns)**:
   ```bash
   datagraph-slicer slice --table <model_name> --max-tokens 1500
   datagraph-slicer slice --metric <metric_name> --max-tokens 800
   ```
3. **Generate a `<migration_slice>` scaffold for migrating physical tables + legacy views to a Snowflake `CREATE SEMANTIC VIEW`**:
   ```bash
   datagraph-slicer scaffold --target-view <SV_NAME>
   datagraph-slicer slice --purpose migration --target-view <SV_NAME>
   ```
4. **Deterministically validate Snowflake `CREATE SEMANTIC VIEW` DDL and Cortex Analyst YAML against compiler & governance rules (`SV_*`)**:
   ```bash
   datagraph-slicer validate --semantic-view <path/to/sv.sql>
   datagraph-slicer validate --cortex-yaml <path/to/semantic_model.yaml>
   ```
5. **Trace column-level lineage & transformations across staging -> intermediate -> marts**:
   ```bash
   datagraph-slicer flow --metric <column_or_metric_name>
   datagraph-slicer flow --metric <column_or_metric_name> --from <model_a> --to <model_b>
   ```
6. **Check upstream dependencies and downstream blast radius before editing**:
   ```bash
   datagraph-slicer impact --table <model_name>
   ```
7. **Warehouse centrality map**:
   ```bash
   datagraph-slicer map --max-tokens 1500
   ```
8. **Audit changes for grain drift, dropped filters, cycles, or PII leaks**:
   ```bash
   datagraph-slicer delta --base HEAD --head WORKING_TREE
   ```

## Recommended Workflow for dbt & Snowflake Semantic View Migration Tasks
1. For database-to-Semantic-View migrations, run `datagraph-slicer scaffold --target-view <SV_NAME>` first to obtain the verified `PRIMARY KEY`s, cycle-free `RELATIONSHIPS` (`child (fk) REFERENCES parent (pk)`), column types, and legacy reporting view `WHERE` filters.
2. After writing your `CREATE OR REPLACE SEMANTIC VIEW` SQL or Cortex Analyst YAML, run `datagraph-slicer validate --semantic-view <file.sql>` (or `--cortex-yaml <file.yaml>`) to catch illegal top-level `WHERE` clauses (`SV_INVALID_TOP_LEVEL_WHERE`), incomplete composite keys (`SV_INCOMPLETE_COMPOSITE_KEY`), self-referential/cyclic relationships, unaggregated metrics, ratio-of-averages (`SV_NON_ADDITIVE_RATIO_AVERAGING`), dropped eligibility filters (`SV_DROPPED_ELIGIBILITY_FILTER`), and PII leaks (`SV_METADATA_PII_LEAK`).
3. For dbt model tasks, run `datagraph-slicer slice --table <target_model> --max-tokens 1500` or `datagraph-slicer flow --metric <column_name>` and verify with `dbt build`.
