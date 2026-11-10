---
name: datagraph-slicer
description: Static data warehouse, dbt, and Snowflake Semantic View graph slicer (sync, slice, flow, impact, delta, map, route). Use for localizing dbt models, upstream/downstream columns, CTE transformations, WHERE filter predicates, blast radius, and bounded <semantic_slice> XML contexts before reading or modifying SQL/YAML files.
---

# datagraph-slicer

Use `datagraph-slicer` to query the pre-indexed SQLite warehouse graph (`.datagraph/graph.sqlite`) instead of grepping or reading dozens of dbt SQL files.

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
3. **Trace column-level lineage & transformations across staging -> intermediate -> marts**:
   ```bash
   datagraph-slicer flow --metric <column_or_metric_name>
   datagraph-slicer flow --metric <column_or_metric_name> --from <model_a> --to <model_b>
   ```
4. **Check upstream dependencies and downstream blast radius before editing**:
   ```bash
   datagraph-slicer impact --table <model_name>
   ```
5. **Warehouse centrality map**:
   ```bash
   datagraph-slicer map --max-tokens 1500
   ```
6. **Audit changes for grain drift, dropped filters, cycles, or PII leaks**:
   ```bash
   datagraph-slicer delta --base HEAD --head WORKING_TREE
   ```

## Recommended Workflow for dbt Tasks
1. Run `datagraph-slicer slice --table <target_model> --max-tokens 1500` or `datagraph-slicer flow --metric <column_name>` to immediately see the exact SQL file paths, column formulas, and upstream model columns.
2. Read and edit only the specific SQL/YAML files identified by the graph slice.
3. Run `dbt run` / `dbt build` to verify your changes compile and execute cleanly.
