"""
run_queries.py -- run every statement of queries.sql (Q1..Q20) and write the
results to a text report.

    python run_queries.py [--sql queries.sql] [--out report_output.txt] [--max-rows 40]

Credentials are asked the same way as in the main program.
"""

import argparse
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "Mesh-Join"))   # shared start-up prompts
from dwh_startup import collect_inputs, connect  # noqa: E402

SQL_FILE = os.path.join(HERE, "queries.sql")
HEADER = re.compile(r"^--\s*(Q\d+):\s*(.+)$")


def parse_blocks(sql_text: str):
    """Return [(label, [statement, ...]), ...] in file order."""
    blocks, label, body = [], None, []

    def flush():
        if label:
            code = "\n".join(body)
            stmts = [s.strip() for s in code.split(";") if s.strip()]
            blocks.append((label, stmts))

    for line in sql_text.splitlines():
        m = HEADER.match(line.strip())
        if m:
            flush()
            label, body = f"{m.group(1)}: {m.group(2).strip()}", []
            continue
        if line.strip().startswith("--"):
            continue
        if label:
            body.append(line)
    flush()
    return blocks


def fmt_table(cols, rows, max_rows):
    if not rows:
        return "  (no rows)"
    shown = rows[:max_rows]
    w = [max(len(str(c)), *(len(str(r[i])) for r in shown)) for i, c in enumerate(cols)]
    sep = "+" + "+".join("-" * (x + 2) for x in w) + "+"
    out = [sep, "|" + "|".join(f" {str(c):<{x}} " for c, x in zip(cols, w)) + "|", sep]
    out += ["|" + "|".join(f" {str(v):<{x}} " for v, x in zip(r, w)) + "|" for r in shown]
    out.append(sep)
    if len(rows) > max_rows:
        out.append(f"  ... {len(rows) - max_rows} more rows")
    return "\n".join(out)


def run_all(cfg, sql_path, out_path, max_rows):
    with open(sql_path, encoding="utf-8") as f:
        blocks = parse_blocks(f.read())

    conn = connect(cfg)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*), MIN(t.event_time), MAX(t.event_time) "
                "FROM fact_sales f JOIN dim_time t ON t.time_key = f.time_key")
    n, lo, hi = cur.fetchone()
    lines = ["=" * 72, "  DW ANALYSIS -- OLAP queries Q1..Q20",
             f"  database : {cfg['database']}@{cfg['host']}",
             f"  run at   : {time.strftime('%Y-%m-%d %H:%M:%S')}",
             f"  facts    : {n}   (event_time {lo} .. {hi})", "=" * 72]

    failures = 0
    for label, stmts in blocks:
        lines += ["", "=" * 72, f"  {label}", "=" * 72]
        for sql in stmts:
            try:
                t0 = time.monotonic()
                cur.execute(sql)
                if cur.description:
                    rows = cur.fetchall()
                    cols = [d[0] for d in cur.description]
                    lines.append(f"  rows: {len(rows)}   ({(time.monotonic() - t0) * 1000:.0f} ms)")
                    lines.append(fmt_table(cols, rows, max_rows))
                else:
                    conn.commit()
                    lines.append(f"  OK: {sql.split(chr(10))[0][:70]}")
            except Exception as exc:
                failures += 1
                lines.append(f"  ERROR: {exc}")
        print(f"{label[:60]:<60} done", flush=True)
    cur.close()
    conn.close()

    report = "\n".join(lines) + "\n"
    if out_path:
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(report)
        print(f"\nreport written -> {os.path.abspath(out_path)}")
    print(f"{len(blocks)} questions, {failures} failed statements")
    return failures


def main(argv=None):
    ap = argparse.ArgumentParser(description="Run the 20 DW analysis queries")
    ap.add_argument("--sql", default=SQL_FILE)
    ap.add_argument("--out", default=os.path.join(HERE, "report_output.txt"))
    ap.add_argument("--max-rows", type=int, default=40)
    args = ap.parse_args(argv)
    cfg = collect_inputs()
    raise SystemExit(1 if run_all(cfg, args.sql, args.out, args.max_rows) else 0)


if __name__ == "__main__":
    main()
