# repro-skip

Minimal, kernel-only reproduction of a boolean-column stats-skipping regression: a file whose
`value1` min/max stats are both `true` should be pruned by the predicate `value1 = false`, but
isn't. First confirmed broken at commit `e34df52ce6731622d2d4c33302d0d348b3efd882` ("fix: drop
predicate refs to non-stats columns during rewrite", #2575); still present as of this branch's
base commit.

## Run it

```sh
# 1. Generate the table (needs duckdb + deltalake + pyarrow)
python3 -m venv .venv && source .venv/bin/activate
pip install duckdb deltalake pyarrow
python3 gen_bool_table.py /tmp/repro_table_bool

# 2. Run the repro against this checkout's kernel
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
