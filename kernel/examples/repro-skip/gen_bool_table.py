#!/usr/bin/env python3
"""Generates the boolean-partitioned table used by the repro-skip example.

Requires: duckdb, deltalake (pip install duckdb deltalake pyarrow)
Usage: python3 gen_bool_table.py <output-dir>
"""
import sys

import duckdb
from deltalake import write_deltalake

out_path = sys.argv[1]

con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
con.sql(
    "CREATE table test_table as select i::bool as value1, (i)::bool as value2, "
    "(i)::bool as value3, i::bool as part from range(0,5) tbl(i)"
)
test_table_arrow = con.sql("FROM test_table;").arrow()
write_deltalake(f"{out_path}/delta_lake", test_table_arrow, partition_by=["part"])
print("wrote", out_path)
