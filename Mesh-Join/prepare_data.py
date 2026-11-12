"""
prepare_data.py -- spec Sec. 9, step 2 in one run.

  1. read + clean the Online Retail file            (step1_read_excel.py)
  2. split every shopping cart with the MD5 rule    int(md5(invoice)[:8],16) % 10
        0-6 -> online (sales_mode 0)    7-9 -> physical store (sales_mode 1)
  3. write the online carts to online_sales_stream.csv
  4. build the Master Data from the cleaned ids     (step3_master_data.py),
     write customer_master_data.csv / product_master_data.csv / store_list.csv
     and LOAD both master tables into MySQL (MESHJOIN reads them from there)
  5. sort the physical carts by event_time, cut them into 48 groups and load
     them into the staging table periodic_sales_data
  6. write data_note.txt (source, rules, cleaning counts, partition counts,
     smallest / largest group) for the Data folder and the report

Run create_dw.sql (or setup_db.py) first. Credentials and the online-file path
are asked at run time (the password is typed, never stored).

    python prepare_data.py [--input ../Data/online_retail.xlsx] [--out-dir ../Data]
                           [--download-date 2026-11-01] [--create-db]
"""

import argparse
import datetime as dt
import hashlib
import math
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import step1_read_excel as step1
from step3_master_data import (build_customer_master, build_product_master,
                               build_store_list, CUSTOMER_MASTER_FILE,
                               PRODUCT_MASTER_FILE, STORE_LIST_FILE)
from dwh_startup import collect_inputs, connect, DATA_DIR

ONLINE, PHYSICAL = 0, 1
N_GROUPS = 48            # periodic groups
PARTITION_SIZE = 500     # master-data tuples per partition
BATCH = 5000             # rows per executemany

STREAM_COLS = ["transaction_id", "customer_id", "product_id",
               "quantity", "unit_price", "event_time", "sales_mode"]


# ---------------------------------------------------------------
# Split rule
# ---------------------------------------------------------------
def bucket(invoice: str) -> int:
    """int(MD5(invoice)[:8], 16) % 10  (invoice as UTF-8 text)."""
    return int(hashlib.md5(str(invoice).encode("utf-8")).hexdigest()[:8], 16) % 10


def split_channels(df: pd.DataFrame) -> pd.DataFrame:
    """Add sales_mode per SHOPPING CART (never per product)."""
    cart_bucket = {inv: bucket(inv) for inv in df["transaction_id"].unique()}
    df = df.copy()
    df["sales_mode"] = (df["transaction_id"].map(cart_bucket) >= 7).astype(int)
    return df


def make_periodic_groups(physical: pd.DataFrame) -> pd.DataFrame:
    """Sort by event_time, cut into N_GROUPS near-equal contiguous groups."""
    physical = physical.sort_values("event_time", kind="mergesort").reset_index(drop=True)
    n = len(physical)
    physical["release_group"] = (np.arange(n) * N_GROUPS) // n
    physical["release_hour"] = physical["release_group"]   # simulated hour of release
    physical["released"] = 0
    return physical


# ---------------------------------------------------------------
# MySQL loading
# ---------------------------------------------------------------
REQUIRED_TABLES = ["customer_master", "product_master", "periodic_sales_data", "shed_table"]


def check_tables(cur, db: str) -> None:
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (db,))
    have = {r[0].lower() for r in cur.fetchall()}
    missing = [t for t in REQUIRED_TABLES if t not in have]
    if missing:
        sys.exit(f"Missing tables in '{db}': {missing}\n"
                 f"Create them first:  python setup_db.py   (or run Create-DW/create_dw.sql), "
                 f"or pass --create-db to this script.")


def insert_batches(conn, cur, sql: str, records: list) -> None:
    for i in range(0, len(records), BATCH):
        cur.executemany(sql, records[i:i + BATCH])
    conn.commit()


def load_master_tables(conn, cur, customers: pd.DataFrame, products: pd.DataFrame) -> None:
    cur.execute("TRUNCATE TABLE customer_master")
    cur.execute("TRUNCATE TABLE product_master")

    crec = [(i + 1, int(r.customer_id), r.gender, r.age_group, r.occupation,
             r.city_category, r.stay_in_current_city_years, r.marital_status)
            for i, r in enumerate(customers.itertuples(index=False))]
    insert_batches(conn, cur,
        "INSERT INTO customer_master (row_no, customer_id, gender, age_group, occupation, "
        "city_category, stay_in_current_city_years, marital_status) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", crec)

    prec = [(i + 1, r.product_id, r.product_name, r.product_category,
             r.supplier_id, r.supplier_name)
            for i, r in enumerate(products.itertuples(index=False))]
    insert_batches(conn, cur,
        "INSERT INTO product_master (row_no, product_id, product_name, product_category, "
        "supplier_id, supplier_name) VALUES (%s,%s,%s,%s,%s,%s)", prec)


def load_staging(conn, cur, physical: pd.DataFrame) -> None:
    cur.execute("TRUNCATE TABLE periodic_sales_data")
    cur.execute("TRUNCATE TABLE shed_table")        # a fresh prepare = a fresh run
    ev = physical["event_time"].dt.strftime("%Y-%m-%d %H:%M:%S")
    records = list(zip(
        physical["transaction_id"], physical["customer_id"].astype(int),
        physical["product_id"], physical["quantity"].astype(int),
        physical["unit_price"].astype(float), ev,
        physical["sales_mode"].astype(int), physical["release_hour"].astype(int),
        physical["release_group"].astype(int), physical["released"].astype(int)))
    insert_batches(conn, cur,
        "INSERT INTO periodic_sales_data (transaction_id, customer_id, product_id, quantity, "
        "unit_price, event_time, sales_mode, release_hour, release_group, released) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", records)


# ---------------------------------------------------------------
# Main
# ---------------------------------------------------------------
def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Prepare data: clean, split, master data, staging")
    ap.add_argument("--input", default=step1.FILE_PATH, help="Online Retail .xlsx file")
    ap.add_argument("--out-dir", default=DATA_DIR, help="folder for the master CSVs and data note (default ../Data)")
    ap.add_argument("--download-date", default=None,
                    help="date you downloaded the file (default: the file's modified date)")
    ap.add_argument("--create-db", action="store_true",
                    help="run create_dw.sql first (same as running setup_db.py)")
    args = ap.parse_args(argv)

    if not os.path.isfile(args.input):
        sys.exit(f"Input file not found: {args.input}  (use --input PATH)")
    os.makedirs(args.out_dir, exist_ok=True)

    print("=== prepare_data: clean, split, master data, staging ===")
    cfg = collect_inputs()
    online_path = cfg["online_file"]

    if args.create_db:
        import setup_db
        n = setup_db.run_script(cfg, setup_db.DEFAULT_SQL)
        print(f"create_dw.sql executed ({n} statements)")

    # 1. read + clean --------------------------------------------------
    df = step1.load_cleaned_df(args.input, verbose=True)
    counts = dict(step1.CLEANING_COUNTS)

    # 2. split ---------------------------------------------------------
    df = split_channels(df)
    n_carts = df["transaction_id"].nunique()

    # 3. online stream -> CSV -----------------------------------------
    online = df.loc[df["sales_mode"] == ONLINE, STREAM_COLS]
    online.to_csv(online_path, index=False)
    online_carts = online["transaction_id"].nunique()
    print("\n--- Online sales stream (CSV) ---")
    print(f"carts online: {online_carts} ({online_carts / n_carts:.2%})")
    print(f"rows written: {len(online)} ({len(online) / len(df):.2%}) -> {os.path.abspath(online_path)}")

    # 4. master data ---------------------------------------------------
    customers = build_customer_master(df)
    products = build_product_master(df)
    stores = build_store_list()
    customers.to_csv(os.path.join(args.out_dir, CUSTOMER_MASTER_FILE), index=False)
    products.to_csv(os.path.join(args.out_dir, PRODUCT_MASTER_FILE), index=False)
    stores.to_csv(os.path.join(args.out_dir, STORE_LIST_FILE), index=False)
    cust_parts = math.ceil(len(customers) / PARTITION_SIZE)
    prod_parts = math.ceil(len(products) / PARTITION_SIZE)
    print("\n--- Master data ---")
    print(f"customer master: {len(customers)} tuples -> {cust_parts} partitions of {PARTITION_SIZE}")
    print(f"product master : {len(products)} tuples -> {prod_parts} partitions of {PARTITION_SIZE}")
    print(f"products named UNKNOWN: {int((products['product_name'] == 'UNKNOWN').sum())}")

    # 5. periodic groups -----------------------------------------------
    physical = make_periodic_groups(df.loc[df["sales_mode"] == PHYSICAL, STREAM_COLS])
    n_phys_carts = n_carts - online_carts
    sizes = physical.groupby("release_group").size()
    gmin, gmax = int(sizes.min()), int(sizes.max())
    print("\n--- Physical store (staging table periodic_sales_data) ---")
    print(f"carts physical: {n_phys_carts} ({n_phys_carts / n_carts:.2%})")
    print(f"rows to load : {len(physical)} in {N_GROUPS} groups")
    print(f"smallest group: #{int(sizes.idxmin())} -> {gmin} rows")
    print(f"largest group : #{int(sizes.idxmax())} -> {gmax} rows")

    # 6. load MySQL ------------------------------------------------------
    conn = connect(cfg)
    cur = conn.cursor()
    check_tables(cur, cfg["database"])
    load_master_tables(conn, cur, customers, products)
    load_staging(conn, cur, physical)

    cur.execute("SELECT COUNT(*) FROM customer_master"); c_db = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM product_master");  p_db = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*), COUNT(DISTINCT release_group), SUM(released) FROM periodic_sales_data")
    s_db, g_db, rel = cur.fetchone()
    cur.close(); conn.close()
    print("\n--- Loaded into MySQL ---")
    print(f"{cfg['database']}.customer_master      : {c_db} rows")
    print(f"{cfg['database']}.product_master       : {p_db} rows")
    print(f"{cfg['database']}.periodic_sales_data  : {s_db} rows, {g_db} groups, released={int(rel or 0)}")
    assert (c_db, p_db, s_db, g_db) == (len(customers), len(products), len(physical), N_GROUPS), \
        "row counts in MySQL do not match what was prepared"

    # 7. data note -------------------------------------------------------
    dl = args.download_date or dt.date.fromtimestamp(os.path.getmtime(args.input)).isoformat()
    note = f"""DATA NOTE
=========
Source   : Chen, D., Sain, S. L., and Guo, K. Online Retail. UCI Machine Learning Repository.
           https://archive.ics.uci.edu/dataset/352/online+retail
Downloaded: {dl}   (file: {os.path.basename(args.input)})

Cleaning rules (spec Sec. 3): drop cancellations (transaction_id starts with 'C');
keep quantity > 0, unit_price > 0 and a present customer_id. Nothing else is dropped.
  transactions before cleaning : {counts['before']}
  cancellation rows            : {counts['cancellations']}
  transactions after cleaning  : {counts['after']}

sales_mode rule (per shopping cart / transaction_id): int(MD5(transaction_id)[:8], 16) % 10
  remainder 0-6 -> online (sales_mode 0), 7-9 -> physical store (sales_mode 1)
  carts: {n_carts} total, {online_carts} online ({online_carts / n_carts:.2%}), {n_phys_carts} physical ({n_phys_carts / n_carts:.2%})
  rows : {len(online)} online ({len(online) / len(df):.2%}), {len(physical)} physical ({len(physical) / len(df):.2%})

Master data (deterministic: stable(text, n) = int(MD5(text)[:8], 16) % n, no random numbers)
  customer master : {len(customers)} tuples = {cust_parts} partitions of {PARTITION_SIZE}
  product master  : {len(products)} tuples = {prod_parts} partitions of {PARTITION_SIZE}
  stores          : 5 fixed stores (store_list.csv)
  gender          : stable(customer_id, 2)            Male, Female
  age_group       : stable(customer_id+"age", 7)      0-17,18-25,26-35,36-45,46-50,51-55,55+
  occupation      : stable(customer_id+"occ", 10)     Student..Other
  city_category   : stable(customer_id+country, 3)    A, B, C (country of first cleaned transaction)
  stay years      : stable(customer_id+"stay", 5)     0, 1, 2, 3, 4+
  marital_status  : stable(customer_id+"mar", 2)      Single, Married
  product_name    : longest cleaned Description for the product_id (UNKNOWN if none)
  product_category: stable(product_id+"cat", 10)      Home Decor..Other
  supplier        : stable(product_id, 5)             SUP01..SUP05
  store           : online cart -> store 1 (Online, Web);
                    store cart  -> 2 + int(MD5(transaction_id)[:8], 16) % 4

Periodic data: sorted by event_time and cut into {N_GROUPS} groups
  smallest group : {gmin} transactions
  largest group  : {gmax} transactions

Files: {os.path.basename(online_path)}, {CUSTOMER_MASTER_FILE}, {PRODUCT_MASTER_FILE}, {STORE_LIST_FILE}
"""
    note_path = os.path.join(args.out_dir, "data_note.txt")
    with open(note_path, "w", encoding="utf-8") as f:
        f.write(note)
    print(f"\ndata note written -> {os.path.abspath(note_path)}")


if __name__ == "__main__":
    main()
