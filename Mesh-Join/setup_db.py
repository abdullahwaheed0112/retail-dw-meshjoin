"""
Run Create-DW/create_dw.sql against MySQL (drops + recreates the working
tables, the star schema and the STORE_QUARTERLY_SALES view).

Credentials are asked at run time (host, port, database, user, hidden
password) exactly like the main program. The database you type is created
if needed and used instead of the name written in the .sql file.

    python setup_db.py [--sql ../Create-DW/create_dw.sql]
"""

import argparse
import os
import re
import sys

from dwh_startup import collect_inputs, connect

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_SQL = os.path.join(HERE, "..", "Create-DW", "create_dw.sql")


def split_statements(sql_text: str):
    """Strip '--' comments and split on ';' (the script has no procedures)."""
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    for stmt in "\n".join(lines).split(";"):
        stmt = stmt.strip()
        if stmt:
            yield stmt


def run_script(cfg: dict, sql_path: str) -> int:
    if not os.path.isfile(sql_path):
        sys.exit(f"SQL script not found: {sql_path}  (use --sql PATH)")
    with open(sql_path, encoding="utf-8") as f:
        statements = list(split_statements(f.read()))

    conn = connect(cfg, use_database=False)
    cur = conn.cursor()
    db = cfg["database"]
    cur.execute(f"CREATE DATABASE IF NOT EXISTS `{db}`")
    cur.execute(f"USE `{db}`")

    done = 0
    for stmt in statements:
        head = re.sub(r"\s+", " ", stmt[:40]).upper()
        if head.startswith("CREATE DATABASE") or head.startswith("USE "):
            continue            # database comes from the startup prompt
        cur.execute(stmt)
        done += 1
    conn.commit()
    cur.close()
    conn.close()
    return done


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Create the working tables and the DW")
    ap.add_argument("--sql", default=DEFAULT_SQL, help="path to create_dw.sql")
    args = ap.parse_args(argv)

    cfg = collect_inputs()
    n = run_script(cfg, args.sql)
    print(f"Executed {n} statements on {cfg['user']}@{cfg['host']}:{cfg['port']}/{cfg['database']}")
    print("Working tables, star schema and view STORE_QUARTERLY_SALES are ready.")


if __name__ == "__main__":
    main()
