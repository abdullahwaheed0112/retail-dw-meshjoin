"""
Single source of truth for the DWH program's startup configuration.

  * fixed program parameters (rates, simulated hour, buffer limit)
  * collect_inputs()  -> host, port, database, user, PASSWORD, online-file path
  * connect(cfg)      -> open a mysql-connector connection

The password is always typed at run time (hidden) and is never hard-coded.
The MYSQL_* environment variables are used ONLY as defaults for the plain
fields and for non-interactive runs (piped demos / CI) where there is no
terminal to prompt on.
"""

import os
import sys

# ---------------------------------------------------------------
# Fixed program parameters (single source of truth for all threads)
# ---------------------------------------------------------------
PEAK_RATE = 80               # transactions/second during peak hours
NON_PEAK_RATE = 10           # transactions/second during non-peak hours
SIMULATED_HOUR_SECONDS = 60  # 1 simulated hour == 60 real seconds
STREAM_BUFFER_LIMIT = 1000   # MESHJOIN stream buffer capacity (transactions)
# Data folder of the submission (../Data next to Mesh-Join)
DATA_DIR = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "Data"))
DEFAULT_ONLINE_FILE = os.path.join(DATA_DIR, "online_sales_stream.csv")


def _defaults():
    return {
        "host": os.getenv("MYSQL_HOST", "localhost"),
        "port": os.getenv("MYSQL_PORT", "3306"),
        "database": os.getenv("MYSQL_DB", "dwh_project"),
        "user": os.getenv("MYSQL_USER", "root"),
        "password": os.getenv("MYSQL_PWD", ""),   # non-interactive runs only
        "online_file": os.getenv("DWH_ONLINE_FILE", DEFAULT_ONLINE_FILE),
    }


def _read_password() -> str:
    """Prompt for the password without echoing it."""
    if os.name == "nt":  # getpass misbehaves in Windows Terminal
        try:
            from prompt_toolkit import prompt
            return prompt("  Password (input hidden) : ", is_password=True)
        except ImportError:
            pass
    import getpass
    return getpass.getpass("  Password (input hidden) : ")


def collect_inputs(interactive=None) -> dict:
    """Ask for host, port, database, user, password and the online-file path.

    interactive=None -> auto-detect (prompt only when a terminal is attached).
    Non-interactive: defaults / environment values are returned unchanged.
    """
    if interactive is None:
        interactive = bool(sys.stdin and sys.stdin.isatty())

    cfg = _defaults()
    if not interactive:
        return cfg

    print("--- Startup: connection details ---")
    try:
        cfg["host"] = input(f"  Database host [{cfg['host']}]      : ").strip() or cfg["host"]
        cfg["port"] = input(f"  Database port [{cfg['port']}]      : ").strip() or cfg["port"]
        cfg["database"] = input(f"  Database name [{cfg['database']}]  : ").strip() or cfg["database"]
        cfg["user"] = input(f"  Username [{cfg['user']}]            : ").strip() or cfg["user"]
        cfg["password"] = _read_password()      # always asked, never defaulted
        cfg["online_file"] = (input(f"  Online file path [{cfg['online_file']}]: ").strip()
                              or cfg["online_file"])
    except EOFError:
        # stdin closed (piped / scripted run): keep the defaults / MYSQL_* values
        print("\n  (no terminal input -- using defaults and MYSQL_* environment values)")
        return _defaults()
    return cfg


def connect(cfg: dict, use_database: bool = True):
    """Open a mysql-connector connection from a collect_inputs() dict."""
    import mysql.connector
    kwargs = dict(host=cfg["host"], port=int(cfg["port"]),
                  user=cfg["user"], password=cfg["password"])
    if use_database:
        kwargs["database"] = cfg["database"]
    return mysql.connector.connect(**kwargs)


def print_startup_details(cfg: dict) -> None:
    """Print the startup summary required by the project spec."""
    print("\n=== Startup configuration ===")
    print(f"Database host : {cfg['host']}")
    print(f"Database port : {cfg['port']}")
    print(f"Database name : {cfg['database']}")
    print(f"Username      : {cfg['user']}")
    print("Password      : **** (typed at run time, never hard-coded)")
    print(f"Online file   : {cfg['online_file']}")

    print("\n--- Program parameters ---")
    print(f"Online stream arrival rate (PEAK)     : {PEAK_RATE} transactions/second")
    print(f"Online stream arrival rate (NON-PEAK) : {NON_PEAK_RATE} transactions/second")
    print(f"Simulated hour duration               : {SIMULATED_HOUR_SECONDS} seconds")
    print(f"Stream buffer limit                   : {STREAM_BUFFER_LIMIT} transactions")
