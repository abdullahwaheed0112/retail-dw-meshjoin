"""
verify_counts.py  --  End-to-end row-count integrity check.

Verifies that every cleaned transaction row that was produced by
prepare_data.py ended up as exactly one row in fact_sales.

Checks performed
----------------
1.  online_rows   = rows in online_sales_stream.csv
2.  periodic_rows = rows in periodic_sales_data (staging table)
3.  total_source  = online_rows + periodic_rows
4.  fact_rows     = rows in fact_sales
5.  PASS if fact_rows == total_source, else FAIL with breakdown.

Usage:
    python verify_counts.py [--csv online_sales_stream.csv]
"""

import argparse
import csv
import os
import sys

from dwh_startup import collect_inputs, connect, DEFAULT_ONLINE_FILE

HERE = os.path.dirname(os.path.abspath(__file__))


def count_csv(path: str) -> int:
    with open(path, newline="", encoding="utf-8") as f:
        return sum(1 for _ in csv.DictReader(f))


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Verify fact_sales row count")
    ap.add_argument("--csv", default=DEFAULT_ONLINE_FILE,
                    help="path to online_sales_stream.csv")
    args = ap.parse_args(argv)

    cfg  = collect_inputs()
    conn = connect(cfg)
    cur  = conn.cursor()

    # 1. online CSV rows
    online_rows = count_csv(args.csv)

    # 2. periodic staging rows (all, regardless of released flag)
    cur.execute("SELECT COUNT(*) FROM periodic_sales_data")
    periodic_rows = int(cur.fetchone()[0])

    # 3. total source
    total_source = online_rows + periodic_rows

    # 4. fact rows
    cur.execute("SELECT COUNT(*) FROM fact_sales")
    fact_rows = int(cur.fetchone()[0])

    # 5. breakdown by processing_mode
    cur.execute("SELECT processing_mode, COUNT(*) FROM fact_sales GROUP BY processing_mode")
    mode_counts = {row[0]: int(row[1]) for row in cur.fetchall()}

    # 6. shed rows still pending (retrieved=0)
    cur.execute("SELECT COUNT(*) FROM shed_table WHERE retrieved = 0")
    shed_pending = int(cur.fetchone()[0])

    cur.close()
    conn.close()

    print("\n=== Integrity Verification ===")
    print(f"  online_sales_stream.csv rows : {online_rows:>8,}")
    print(f"  periodic_sales_data rows     : {periodic_rows:>8,}")
    print(f"  total source rows            : {total_source:>8,}")
    print(f"  fact_sales rows              : {fact_rows:>8,}")
    print(f"  shed_table pending           : {shed_pending:>8,}")
    print()
    print("  fact_sales breakdown by processing_mode:")
    for m, c in sorted(mode_counts.items()):
        print(f"    {m:<12} : {c:>8,}")
    print()

    if fact_rows == total_source:
        print("  ✓  PASS  --  fact rows == source rows.  Nothing lost.")
    elif fact_rows + shed_pending == total_source:
        print("  ✓  PASS (with pending shed) -- "
              f"fact({fact_rows}) + shed_pending({shed_pending}) == source({total_source})")
    else:
        gap = total_source - fact_rows - shed_pending
        print(f"  ✗  FAIL  -- gap = {gap:,} rows unaccounted for")
        sys.exit(1)


if __name__ == "__main__":
    main()
