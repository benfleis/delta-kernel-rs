# repro-skip

Minimal, kernel-only reproduction of a boolean-column stats-skipping regression: a file whose
`value1` min/max stats are both `true` should be pruned by the predicate `value1 = false`, but
isn't. First confirmed broken at commit `e34df52ce6731622d2d4c33302d0d348b3efd882` ("fix: drop
predicate refs to non-stats columns during rewrite", #2575); still present as of this branch's
base commit.

## Run it

```sh
cd /opt/workspace/src/d/delta-kernel-rs
git checkout repro/bool-skip-regression-2575

# 1. generate the test table (needs deltalake + pyarrow -- no duckdb involved anywhere)
cd kernel/examples/repro-skip
python3 -m venv .venv && source .venv/bin/activate && pip install deltalake pyarrow
python3 gen_bool_table.py /tmp/repro_table_bool

# 2. run the repro
cd /opt/workspace/src/d/delta-kernel-rs
cargo run -p repro-skip --release -- file:///tmp/repro_table_bool/delta_lake
```

## Expected vs. actual

Expected (correct behavior, e.g. v0.21.0 / before #2575):

```
Total files visited: 1
```

(only the `part=false` file — the `part=true` file's stats are `min=true, max=true`, which
can't satisfy `value1 = false`)

Actual (broken, from #2575 onward):

```
Total files visited: 2
```

(both files visited — no pruning happens at all, despite `physical_predicate` showing the
predicate was correctly constructed and pushed into the scan)

## Mechanism (and why this may be intentional, not a bug)

Before #2575, `get_min_stat`/`get_max_stat` on `DataSkippingPredicateCreator`
(`kernel/src/scan/data_skipping.rs`) unconditionally referenced `stats_parsed.minValues.<col>`
for any non-partition column, with no type check. #2575 added a gate,
`!self.is_stats_column(col) || !has_min_max_stats(data_type)`, where `has_min_max_stats`
delegates to `is_skipping_eligible_datatype`
(`kernel/src/scan/data_skipping/stats_schema/mod.rs`) — which excludes Boolean, Binary, and
Interval, citing Java kernel's `StatsSchemaHelper.java` as precedent ("min/max statistics
provide minimal skipping benefit or do not have stable protocol-level ordering semantics").

That exclusion list isn't new — it already existed at v0.21.0, used to build the *stats schema*
(which fields get a `minValues`/`maxValues` slot at all). What #2575 changed is enforcing the
same exclusion in the *predicate-rewrite* path, which previously ignored it. The old behavior
only "worked" because delta-rs (the writer used by `gen_bool_table.py`) populates boolean
min/max in the raw JSON stats anyway, and JSON-log stats parsing is permissive enough to read a
field kernel's own schema doesn't officially include.

So this may be an intentional consistency fix rather than a regression to undo — Boolean's
exclusion from min/max skip-eligibility is itself a deliberate, pre-existing,
cross-implementation design choice. Nothing downstream (duckdb-delta) actually depends on the old
behavior: query correctness is unaffected either way, and partition-column pruning (the common
real-world case) is untouched since partition columns bypass this gate entirely.
