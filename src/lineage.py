"""D5: show one integrated row next to its source row and the rules applied.

Usage: python src/lineage.py <source_file> <source_row>
Without arguments: the first Yellow 2025 trip whose duration was corrected for the clock change (R6).
"""

import sys

from audit import RAW, FILES
from transform import RULES, connect, open_model


def record(con, sql: str, params: list) -> dict | None:
    cursor = con.execute(sql, params)
    names, row = [d[0] for d in cursor.description], cursor.fetchone()
    return dict(zip(names, row)) if row else None


def main() -> None:
    con = connect()
    open_model(con)
    if len(sys.argv) == 3:
        file, row = sys.argv[1], int(sys.argv[2])
    else:
        file = FILES["yellow", 2025]
        row = con.execute("SELECT min(source_row) FROM fact WHERE source_file = ? AND rules = 'R6'", [file]).fetchone()[0]
    if file not in FILES.values():
        sys.exit(f"Unknown source file: {file}. Known files: {', '.join(FILES.values())}")
    source = record(con, f"FROM read_parquet('{(RAW / file).as_posix()}', file_row_number = true) WHERE file_row_number = ?", [row])
    target = record(con, "FROM fact WHERE source_file = ? AND source_row = ?", [file, row])
    if source is None:
        sys.exit(f"{file} has no row {row}")
    print(f"SOURCE {file}, row {row}")
    print("\n".join(f"  {k}: {v}" for k, v in source.items()))
    if target is None:
        print("\nNOT INTEGRATED: removed (R1 to R3) or quarantined (R4, R5)")
        return
    print("\nINTEGRATED")
    print("\n".join(f"  {k}: {v}" for k, v in target.items()))
    print("\nRULES APPLIED")
    print("\n".join(f"  {r}: {RULES[r][0]}, {RULES[r][1]}" for r in target["rules"].split(",") if r) or "  none")


if __name__ == "__main__":
    main()
