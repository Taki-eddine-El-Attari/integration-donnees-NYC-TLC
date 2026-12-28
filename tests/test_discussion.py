"""G2: re-identification counts on groups of 1, 4 and 5 trips. Only the first two are below the threshold."""

import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from discussion import RISK  # noqa: E402

found = duckdb.execute(f"SELECT {RISK} FROM (VALUES (1), (4), (5)) t(n)").fetchone()
assert found == (3, 2, 66.67, 10, 5, 50.0, 1, 10.0), found
assert duckdb.execute(f"SELECT {RISK} FROM (VALUES (5)) t(n)").fetchone() == (1, 0, 0.0, 5, 0, 0.0, 0, 0.0)
print("Re-identification counts: 2 cases passed")
