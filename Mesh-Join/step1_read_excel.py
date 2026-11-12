"""
Step 1: Read the Online Retail xlsx, map the attributes to the project's
event-log schema, and clean it with EXACTLY the rules of the spec (Sec. 3):

  keep a transaction only when
      quantity   > 0
      unit_price > 0
      customer_id is present
  and drop cancellations (transaction_id starts with 'C').

Nothing else is dropped (no duplicate removal, no description filter): a row
with a missing Description survives and later gets product_name UNKNOWN.

Ids are normalised ONCE here (canon) so every later file -- online CSV,
staging table, master data, MESHJOIN -- uses identical join keys.

The before/after counts are printed and kept in CLEANING_COUNTS so the
prepare script can write them into the Data note / report.
"""

import os

import pandas as pd

# ---------------------------------------------------------------
# Constants
# ---------------------------------------------------------------
FILE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "Data",
                         "online_retail.xlsx")   # override with --input / argument

COLUMN_MAPPING = {
    "InvoiceNo": "transaction_id",
    "StockCode": "product_id",
    "Description": "product_name",
    "Quantity": "quantity",
    "InvoiceDate": "event_time",
    "UnitPrice": "unit_price",
    "CustomerID": "customer_id",
    "Country": "country",
}

# filled by clean_df(); read by prepare_data.py
CLEANING_COUNTS = {}


def canon(x) -> str:
    """Canonical id text, used for hashing AND for matching across files.
    Unifies int/str product codes (71053 vs '71053') and drops the float
    tail on ids (17850.0 -> '17850')."""
    s = str(x).strip()
    if s.lower() in ("nan", "none", "<na>", ""):
        return ""
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    return s


def load_raw_df(path: str = FILE_PATH) -> pd.DataFrame:
    """Read the xlsx and apply the attribute mapping (raw, uncleaned)."""
    df = pd.read_excel(path)
    return df.rename(columns=COLUMN_MAPPING)


def clean_df(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    def _log(msg: str) -> None:
        if verbose:
            print(msg)

    df = df.copy()
    rows_before = len(df)
    _log("\n--- Cleaning ---")
    _log(f"Number of transactions before cleaning: {rows_before}")

    # Normalise the ids once (text keys), keep customer_id numeric-or-NA.
    df["transaction_id"] = df["transaction_id"].map(canon)
    df["product_id"] = df["product_id"].map(canon)
    df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce")

    # 1. Cancellations: transaction_id starts with 'C' (e.g. 'C536370')
    is_cancel = df["transaction_id"].str.startswith("C")
    _log(f"Cancellations (transaction_id starts with 'C'): {int(is_cancel.sum())}")
    df = df[~is_cancel]

    # 2. quantity > 0
    bad_qty = ~(df["quantity"] > 0)
    _log(f"Rows with quantity <= 0: {int(bad_qty.sum())}")
    df = df[~bad_qty]

    # 3. unit_price > 0
    bad_price = ~(df["unit_price"] > 0)
    _log(f"Rows with unit_price <= 0: {int(bad_price.sum())}")
    df = df[~bad_price]

    # 4. customer_id present
    no_cust = df["customer_id"].isna()
    _log(f"Rows with missing customer_id: {int(no_cust.sum())}")
    df = df[~no_cust]

    df = df.reset_index(drop=True)
    df["customer_id"] = df["customer_id"].astype("int64")

    rows_after = len(df)
    _log(f"Number of transactions after cleaning: {rows_after}")
    _log(f"Dropped: {rows_before - rows_after} rows "
         f"({(rows_before - rows_after) / rows_before:.1%} of the data)")

    CLEANING_COUNTS.clear()
    CLEANING_COUNTS.update(before=rows_before, after=rows_after,
                           cancellations=int(is_cancel.sum()))
    return df


def load_cleaned_df(path: str = FILE_PATH, verbose: bool = False) -> pd.DataFrame:
    """Read + map + clean in one call."""
    return clean_df(load_raw_df(path), verbose=verbose)


def _inspect(df: pd.DataFrame) -> None:
    print("Shape (rows, cols):", df.shape)
    print("\nColumn names and types:")
    print(df.dtypes)
    print("\nFirst 5 rows:")
    print(df.head())
    print("\nMissing values per column:")
    print(df.isna().sum())


def main() -> None:
    """Standalone: read, inspect, clean (no output files)."""
    df_raw = load_raw_df()
    _inspect(df_raw)
    df_clean = clean_df(df_raw, verbose=True)
    print("\nCleaned shape:", df_clean.shape)
    print(df_clean.head())


if __name__ == "__main__":
    main()
