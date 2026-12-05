# Fix-replay results (2026-12-05)

The slicer's job is discovery: starting from evidence of a data problem, hand the fixer the models
that have to change, and say where the slice stopped so the fixer knows when to look further. These
are small-sample numbers meant to find blind spots, not to rank against other tools.

## Method

`benchmarks/run_fix_replay_bench.py` replays remediated issues from real git history. For recent non-merge commits
whose subject looks like a fix (`fix`, `bug`, `correct`, `dedup`, `null`, ...) and that change both
model SQL and test evidence (a changed generic test under `tests:` / `data_tests:` in a schema yml,
a `unit_tests:` entry, or a singular data test under `tests/`):

1. Check out the commit before the fix (sparse worktree limited to the dbt project directory, so a
   blobless clone fetches blobs in batches).
2. Apply only the fix's test-side files (the post-fix schema ymls and singular tests).
3. `sync`, then `slice --format json --max-tokens 4000` anchored on every model whose tests changed
   (singular tests are indexed as models and anchored directly; generic test definitions
   `{% test ... %}` are macros and are not used as anchors).
4. Score the pre-fix models the fix changed (new model files are not targets). A target is **in the
   slice** if it is a slice section or listed under `upstream_dependencies`; **hinted** if it is in the
   slice or named anywhere in `coverage` (frontier, unresolved candidates, incomplete, `next`).
   Columns are scored the same way for columns whose expression the fix changed or removed (needs a
   second, post-fix index). Each slice is also run with `--no-coverage` for the "before" numbers.

Reproduce: `python benchmarks/run_fix_replay_bench.py --repo <clone> [--project-dir warehouse] --commits 12`.
Raw per-commit rows, including how each missed target relates to the anchors in the pre-fix
lineage graph: `benchmarks/results/fix_replay/*.jsonl`.

## Results (`--max-tokens 4000`)

| repo (HEAD) | scored | recall (in slice) | hinted (slice or coverage) | non-anchor targets in slice | non-anchor hinted | columns in slice | columns hinted | median tokens (no coverage) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| cal-itp/data-infra `warehouse/` (f38ab2b) | 10 (2 skipped) | 0.47 | **0.79** | 3/25 | **10/25** | 6/79 | 6/79 | 2,758 (2,199) |
| tuva-health/tuva (599e953) | 6 (2 skipped) | 0.92 | 0.92 | 1/3 | 1/3 | 21/21 | 21/21 | 2,416 (1,853) |
| openedx/aspects-dbt (d948cc1) | 5 | 0.77 | 0.77 | 1/4 | 1/4 | 10/10 | 10/10 | 889 (434) |
| dbt-labs/jaffle-shop (5beb145) | 1 | 1.00 | 1.00 | 0/0 | 0/0 | 2/2 | 2/2 | 1,290 (926) |

Re-run 2026-12-05 after a review of the harness. Commit selection and anchors now come from a
diff of test definitions (a changed `accepted_values` list, `where:` or unit-test row counts; a
doc-only or reordered column does not), and test files are restored through git. Against the first
run: aspects-dbt went from 2 to 5 scored commits (unit-test edits were invisible to the old line
filter), tuva `11aa97b07a2e` gained `core__condition` as an anchor (its unit test changed), and
cal-itp `9035bbc6270c` now has 17 anchors whose slice needs 4,246 tokens, so it is skipped as
"slice failed" (over `--max-tokens`).

- Recall without the coverage block is identical on every repo (0.47 / 0.92 / 0.77 / 1.00): the
  block never displaced a target from the slice, even though the reservation trims slice content
  first (cal-itp `ad497afc69ca`: 3,954 tokens without coverage, 3,846 with).
- "Non-anchor" excludes targets that are the tested model itself, which a slice always contains.
  That is the honest discovery number: the slice alone finds 5 of 32 such targets across the four
  repos; with coverage, 12 of 32. All 7 gains are on cal-itp.
- The block costs ~520 tokens in JSON (median block size 522 cal-itp, 512 tuva, 307 aspects,
  328 jaffle-shop), roughly 20-35% of a median slice. It names a median of 4.5 (cal-itp) / 7.5
  (tuva) relations the slice does not contain, so "hinted" means "one of a handful of named
  places", not "found".
- Skipped: cal-itp `ed0dc522d48f` (tested model added by the fix), cal-itp `9035bbc6270c` (slice over
  budget), tuva `14184218f025` (fix only adds new models), tuva `948ff13c61bb` (only a generic test
  definition changed). Commits rejected before replay (subject not fix-like / no test-side change /
  no model SQL / >15 files): cal-itp 99/19/4/1, tuva 650/72/61/9, aspects 154/59/30/5,
  jaffle-shop 105/6/13/1.

### Repos that could not be scored

- **gitlab.com/gitlab-data/analytics**: `git clone` prompts for credentials and
  `GET /api/v4/projects/gitlab-data%2Fanalytics` returns `404 Project Not Found`; the web URL
  redirects to sign-in. The project is no longer public.
- **github.com/mattermost/mattermost-data-warehouse**: `git clone` returns "Repository not found"
  and the web URL returns 404.
- tuva and aspects-dbt replaced them (public, real fix history, schema tests).

## Where the 27 missed targets sit in the pre-fix lineage graph

| relation to the tested model | missed | hinted by coverage |
| --- | ---: | ---: |
| not lineage-connected (parallel fix in an unrelated model) | 6 | 0 |
| sibling (shares an upstream, not on the anchor's path) | 7 | 0 |
| downstream, 1 hop | 4 | 4 |
| downstream, 2+ hops | 6 | 0 |
| upstream, 2 hops (cut by the token budget) | 3 | 3 |
| upstream, 3+ hops | 1 | 0 |

## Discovery gaps, with the evidence for each

The coverage block does not close these; gaps 1, 2 and 5 now show up in it. The rest are silent.

1. **No downstream lineage in a slice.** A slice expands upstream only. cal-itp `987ba6e7aeef`: the
   test changed on `int_littlepay__unioned_micropayment_adjustments`, the fix went into
   `int_payments__micropayments_adjustments_refunds_joined`, its direct consumer. Not in the slice;
   now named in `depth.frontier` (`direction="downstream"`) and `next`. Same for 3 more targets.
2. **Downstream beyond one hop is invisible even to coverage.** cal-itp `8d30bc269c69` (filter
   `DELETED` micropayments): the test is on `stg_littlepay__micropayments_v3`; the fix also changed
   four `int_payments__*` models 2 hops downstream. Coverage lists only the direct consumer
   (`int_littlepay__unioned_micropayments`). `impact` would find them; `slice` does not suggest it.
3. **Parallel fixes across sibling models.** 13 of 27 misses. tuva `ac383ca20040` (enrollment
   exploded per member-month): the tests changed on `core__eligibility` and `core__member_months`;
   the fix also changed `claims_enrollment__flag_claims_with_enrollment` and its `_rx_` twin, which
   share `normalized_input__eligibility` upstream but are not on the anchors' path. cal-itp
   `f6a096b98b36` converts eight `*_message_age_summary` models to microbatch; one has a test.
   Lineage cannot reach these; a name-family or shared-source hint could.
4. **Refs inside macro arguments are dropped from lineage.** When a model's Jinja cannot be rendered
   (`jinja_opaque`, 445 of 680 cal-itp models), the regex fallback only captures bare
   `{{ ref('x') }}`. On cal-itp HEAD, 85 of 1,096 `ref()`/`source()` calls (36 models) are missing
   from the graph, e.g. `models/intermediate/gtfs_quality/int_gtfs_quality__guideline_checks_long.sql`
   loses `int_gtfs_quality__shapes_valid` and two more. Coverage cannot report an edge the graph
   never recorded; the fix belongs in the ingestor's fallback (scan `ref(`/`source(` anywhere,
   ignoring `{# #}` comments).
5. **Budget cuts hop-2 upstream without saying so (fixed by coverage).** cal-itp `6ac595a779f2`: the
   fix is in `stg_littlepay__refunds_v3`, 2 hops upstream of the tested
   `int_payments__refunds_deduped`; at 4,000 tokens the slice sheds hop-2 tables. Before: silent.
   Now: `budget.dropped` and a `frontier` entry naming it.
6. **Jinja placeholders look like real SQL (now flagged).** jaffle-shop `stg_orders`: the slice
   listed `subtotal = 1`, `order_total = 1` because unrendered `{{ cents_to_dollars(...) }}` calls are
   replaced with `1`. Coverage now says "4 column expressions contain unrendered Jinja (shown as 1)" (only projections
   whose source text holds `{{ }}`, not genuine constants) and names
   `macros/cents_to_dollars.sql`.
7. **Long models lose their SQL silently (now flagged).** `sql_definition` is omitted above 2,000
   characters; 291 of 680 indexed cal-itp models exceed it (e.g. `int_payments__refunds_deduped`, 10,380
   chars). Coverage now says so and names the file to read.
8. **Column anchors landed on the wrong model, unlabeled (now fixed and flagged).** jaffle-shop
   `slice customers.customer_name` returned a slice titled `TABLE stg_customers.customer_name` with
   no lineage: `customers` uses `SELECT *` so the column only exists on `stg_customers`, and the
   qualifier was ignored. Column anchors now slice the parent model, and `anchor_fallbacks` says
   "qualifier customers did not match; matched leaf name customer_name".
9. **Columns behind `SELECT *` are unbound.** 673 of 680 indexed cal-itp models have an incomplete column
   list; e.g. jaffle-shop `customers.lifetime_spend` reads `orders.order_total`, which `orders` only
   passes through `select *`. Coverage lists the unbound column with its likely origin
   (`col:stg_orders.order_total`); `flow customers.lifetime_spend` still returns no transformations.

10. **Macro files are indexed as models.** `macros/*.sql` is parsed as SQL models (44 on cal-itp;
    jaffle-shop logs `sql_parse_error` for `macros/cents_to_dollars.sql`). Harmless to slices, but it
    inflates model counts and is why coverage can point at a macro file by path.

Column recall is low on cal-itp (6/79) because 71 of those columns sit in the eight
not-lineage-connected microbatch models from gap 3.
