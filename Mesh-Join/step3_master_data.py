"""
Step 3: Generate master (dimension) data from the cleaned log.

Master data is derived only from the ids that remain after cleaning, and
every value is produced by a deterministic rule -- never a random number --
so the same id always receives the same attributes across runs.

stable(text, n) = int(md5(text.encode("utf-8"))[:8], 16) % n   (0-based list index)

Outputs (on disk, kept for the whole run):
  - customer_master.csv : customer_id, gender, age_group, occupation,
                          city_category, stay_in_current_city_years, marital_status
  - product_master.csv  : product_id, product_name, product_category,
                          supplier_id, supplier_name
  - store_list.csv      : store_id, store_name, city  (5 fixed stores; small
                          lookup that lives in memory during enrichment)

Note: the store_id *per transaction* and the shed_table are transactional and
belong to the enrichment/shedding step, not this master-data step.
"""

import hashlib
import os
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from step1_read_excel import load_cleaned_df, canon
from dwh_startup import DATA_DIR

# ---------------------------------------------------------------
# Output files (on disk)
# ---------------------------------------------------------------
CUSTOMER_MASTER_FILE = "customer_master_data.csv"
PRODUCT_MASTER_FILE = "product_master_data.csv"
STORE_LIST_FILE = "store_list.csv"

# ---------------------------------------------------------------
# Fixed value lists (index == stable(...) result)
# ---------------------------------------------------------------
GENDERS = ["Male", "Female"]
AGE_GROUPS = ["0-17", "18-25", "26-35", "36-45", "46-50", "51-55", "55+"]
OCCUPATIONS = ["Student", "Engineer", "Teacher", "Executive", "Clerk",
               "Healthcare", "Retail", "Homemaker", "Artist", "Other"]
CITY_CATEGORIES = ["A", "B", "C"]
STAY_YEARS = ["0", "1", "2", "3", "4+"]
MARITAL_STATUS = ["Single", "Married"]
PRODUCT_CATEGORIES = ["Home Decor", "Kitchen", "Stationery", "Toys",
                      "Seasonal Gifts", "Bags", "Jewelry", "Garden", "Party", "Other"]
SUPPLIERS = [
    ("SUP01", "Northwind Supplies"),
    ("SUP02", "Atlantic Gifts Ltd"),
    ("SUP03", "Midlands Wholesale"),
    ("SUP04", "Celtic Craft Co"),
    ("SUP05", "EuroPack Partners"),
]
# 5 fixed stores: (store_id, store_name, city)
STORES = [
    (1, "Online", "Web"),
    (2, "London Bridge", "London"),
    (3, "Manchester Arndale", "Manchester"),
    (4, "Birmingham Bullring", "Birmingham"),
    (5, "Edinburgh Princes", "Edinburgh"),
]


# ---------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------
def stable(text, n: int) -> int:
    """Deterministic bucket: md5(text) first 8 hex chars -> int -> % n."""
    digest = hashlib.md5(str(text).encode("utf-8")).hexdigest()
    return int(digest[:8], 16) % n


# ---------------------------------------------------------------
# Customer master
# ---------------------------------------------------------------
def build_customer_master(df: pd.DataFrame) -> pd.DataFrame:
    df = df.assign(customer_id=df["customer_id"].astype("Int64"))

    # Country on the first cleaned transaction for each customer.
    first_country = (
        df.dropna(subset=["customer_id"])
          .groupby("customer_id", sort=False)["country"]
          .first()
    )

    rows = []
    for cid, country in first_country.items():
        s = str(int(cid))
        rows.append({
            "customer_id": s,
            "gender": GENDERS[stable(s, 2)],
            "age_group": AGE_GROUPS[stable(s + "age", 7)],
            "occupation": OCCUPATIONS[stable(s + "occ", 10)],
            "city_category": CITY_CATEGORIES[stable(s + str(country), 3)],
            "stay_in_current_city_years": STAY_YEARS[stable(s + "stay", 5)],
            "marital_status": MARITAL_STATUS[stable(s + "mar", 2)],
        })
    out = pd.DataFrame(rows)
    return out.sort_values("customer_id", key=lambda c: c.astype(int)).reset_index(drop=True)


# ---------------------------------------------------------------
# Product master
# ---------------------------------------------------------------
def _longest_description(series: pd.Series) -> str:
    text = series.dropna().astype(str).str.strip()   # missing Description -> ignored
    text = text[text != ""]
    if text.empty:
        return "UNKNOWN"
    # idxmax -> first longest on ties (deterministic)
    return text.loc[text.str.len().idxmax()]


def build_product_master(df: pd.DataFrame) -> pd.DataFrame:
    df = df.assign(product_id=df["product_id"].map(canon))

    name_by_pid = df.groupby("product_id", sort=False)["product_name"].apply(
        _longest_description
    )

    rows = []
    for pid, name in name_by_pid.items():
        sup_id, sup_name = SUPPLIERS[stable(pid, 5)]
        rows.append({
            "product_id": pid,
            "product_name": name if name else "UNKNOWN",
            "product_category": PRODUCT_CATEGORIES[stable(pid + "cat", 10)],
            "supplier_id": sup_id,
            "supplier_name": sup_name,
        })
    return pd.DataFrame(rows).sort_values("product_id").reset_index(drop=True)


# ---------------------------------------------------------------
# Store list (fixed, in memory -> also written to disk for reference)
# ---------------------------------------------------------------
def build_store_list() -> pd.DataFrame:
    return pd.DataFrame(STORES, columns=["store_id", "store_name", "city"])


def main() -> None:
    print("=== Step 3: generate master data ===")
    df = load_cleaned_df()
    print(f"cleaned rows: {len(df):,}")

    customers = build_customer_master(df)
    products = build_product_master(df)
    stores = build_store_list()

    customers.to_csv(os.path.join(DATA_DIR, CUSTOMER_MASTER_FILE), index=False)
    products.to_csv(os.path.join(DATA_DIR, PRODUCT_MASTER_FILE), index=False)
    stores.to_csv(os.path.join(DATA_DIR, STORE_LIST_FILE), index=False)

    print(f"\nCustomer master: {len(customers)} rows "
          f"-> {CUSTOMER_MASTER_FILE}")
    print(customers.head(5).to_string(index=False))
    print(f"\nProduct master: {len(products)} rows -> {PRODUCT_MASTER_FILE}")
    print(products.head(5).to_string(index=False))
    print(f"\nStore list: {len(stores)} rows -> {STORE_LIST_FILE}")
    print(stores.to_string(index=False))

    # Sanity checks
    print("\n--- Sanity checks ---")
    print("customer_id nulls:", int(customers["customer_id"].isna().sum()))
    print("product_id nulls :", int(products["product_id"].isna().sum()))
    print("products named UNKNOWN:",
          int((products["product_name"] == "UNKNOWN").sum()))
    print("duplicated customer ids:",
          int(customers["customer_id"].duplicated().sum()))
    print("duplicated product ids:",
          int(products["product_id"].duplicated().sum()))


if __name__ == "__main__":
    main()
