# Semantic evidence reliability plan

Project config: default branch main; validation `uv run --with pytest --with duckdb pytest -q`; distribution Python CLI via uv from GitHub; hosted deployment and error tracker not configured.

1. Add failing tests for native verified queries (escaping, multiline, duplicate names and malformed blocks); parse and persist with coverage diagnostics.
2. Add failing scoped freshness tests including scope changes, out-of-scope modifications and in-scope edits; persist scope and invalidate incompatible caches.
3. Add failing AVG ratio tests for duration, actual ratio arithmetic and ratio-named fields; replace substring heuristics with expression/identifier checks and avoid unsupported confident inference.
4. Run full tests, exercise CLI on real scoped dbt graphs, inspect security and correctness, commit and propose PR. Profile full-sync regression separately if practical.
