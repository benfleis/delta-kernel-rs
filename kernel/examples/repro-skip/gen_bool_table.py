#!/usr/bin/env python3
"""Generates the boolean-partitioned table used by the repro-skip example.

Requires: deltalake, pyarrow (pip install deltalake pyarrow)
Usage: python3 gen_bool_table.py <output-dir>
"""
import sys

import pyarrow as pa
from deltalake import write_deltalake

out_path = sys.argv[1]

# i::bool for i in range(0, 5): False, True, True, True, True
values = [i != 0 for i in range(5)]
table = pa.table(
    {
        "value1": pa.array(values, type=pa.bool_()),
        "value2": pa.array(values, type=pa.bool_()),
        "value3": pa.array(values, type=pa.bool_()),
        "part": pa.array(values, type=pa.bool_()),
    }
)
write_deltalake(f"{out_path}/delta_lake", table, partition_by=["part"])
print("wrote", out_path)
