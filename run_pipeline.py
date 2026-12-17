import pandas as pd
import sqlite3

from pathlib import Path

# Paths relative to this file, so the script works from any folder
PROJECT_DIR = Path(__file__).parent
DB_PATH = PROJECT_DIR / "munich_retail.db"
SCHEMA_PATH = PROJECT_DIR / "sql" / "schema.sql"
DATA = PROJECT_DIR / "data" / "munich_retail_sales_raw.csv"

# 1. Connect to the database
conn = sqlite3.connect(DB_PATH)

# 2. Enable foreign key constraints
conn.execute("PRAGMA foreign_keys = ON")

# 3. Read and execute the SQL schema
schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
conn.executescript(schema_sql)

print("Schema created.")

# 4. Import the Data and save the raw version
#make sure we have a precise copy of the original data
df_raw = pd.read_csv(DATA,dtype=str) 
df_raw.to_sql("raw_sales", conn, if_exists="replace", index=False)

#drop columns/lines with issues
df = df_raw.loc[df_raw["store_id"] != "6"].drop(columns=["invoice_number"]).copy()
print(f"Rows read: {len(df_raw)}, excluded (test store 6): {len(df_raw) - len(df)}, kept: {len(df)}")

# --- Step 4a: convert types ---
numeric_columns = [
    "quantity", "unit_price", "base_price", "discount_rate",
    "total_amount", "tax_rate", "tax_amount", "store_size_sqm",
    "store_id", "product_id", "customer_id", "promotion_id",
    "supplier_id", "sales_staff_id", "district_id",
]
for column in numeric_columns:
    # no errors="coerce": unexpected text stops the pipeline instead of silently becoming NaN
    df[column] = pd.to_numeric(df[column])

# transaction_date comes in three formats; each conversion only parses its own format
dates_iso = pd.to_datetime(df["transaction_date"], format="%Y-%m-%d", errors="coerce")
dates_us = pd.to_datetime(df["transaction_date"], format="%m-%d-%Y", errors="coerce")
dates_eu = pd.to_datetime(df["transaction_date"], format="%d/%m/%Y", errors="coerce")
df["transaction_date"] = dates_iso.fillna(dates_us).fillna(dates_eu)

missing_dates = df["transaction_date"].isna().sum()
print(f"Dates that could not be parsed: {missing_dates}")
assert missing_dates == 0, "some dates match none of the three formats"

# --- Step 4b: standardize text ---
# trim + lowercase the free-text columns (ids, time and postal code are left as they are)
text_columns = [
    "transaction_status", "store_name", "store_location", "store_type", "district_name",
    "customer_name", "customer_email", "customer_loyalty_status",
    "product_name", "product_category", "product_subcategory", "product_brand",
    "product_department", "supplier_name", "discount_applied", "payment_method",
    "sales_staff_name", "promotion_name",
]
for column in text_columns:
    df[column] = df[column].str.strip().str.lower()

# value mappings (see README "Value mappings"), applied after lowercasing
df["store_name"] = df["store_name"].replace({"oez münchen": "olympia einkaufszentrum"})
df["supplier_name"] = df["supplier_name"].replace({"dw gmbh": "deutsche waren gmbh"})
df["payment_method"] = df["payment_method"].replace({"mobil zahlung": "mobile zahlung"})
df["product_name"] = df["product_name"].str.removeprefix("copy of ")

# repair email addresses written with "#" instead of "@"
df["customer_email"] = df["customer_email"].str.replace("#", "@")

print("Text columns standardized:", len(text_columns))
print("")
print("columns where different spellings were merged")
for column in ["transaction_status", "store_type", "payment_method"]:
    print(f"  {column}: {sorted(df[column].dropna().unique())}")

# --- Step 4c: data-quality rules with flags (order as in the README) ---
# First fill missing inputs from the stored values (they are consistent with each other),
# then fix wrong values, then recompute totals.
# Each flag is a 0/1 column; together they form the junk dimension dim_dq_flags.

# 1. unit_price_inferred: missing or zero unit price -> base_price * (1 - discount_rate)
bad_price = df["unit_price"].isna() | (df["unit_price"] == 0)
df.loc[bad_price, "unit_price"] = (df["base_price"] * (1 - df["discount_rate"])).round(2)
df["unit_price_inferred"] = bad_price.astype(int)

# 2. quantity_inferred / quantity_missing: missing quantity -> total / unit_price, if whole number
ratio = df["total_amount"] / df["unit_price"]
is_whole = (ratio - ratio.round()).abs() < 0.01
missing_qty = df["quantity"].isna()
can_infer = missing_qty & is_whole
df.loc[can_infer, "quantity"] = ratio.round()
df["quantity_inferred"] = can_infer.astype(int)
df["quantity_missing"] = (missing_qty & ~can_infer).astype(int)

# 3. discount_rate_invalid: discount of 100% or more -> no discount, unit price = list price
#    (valid discounts are 0 or between 5% and 30%)
invalid_discount = df["discount_rate"] >= 1
df.loc[invalid_discount, "discount_rate"] = 0.0
df.loc[invalid_discount, "unit_price"] = df["base_price"]
df["discount_rate_invalid"] = invalid_discount.astype(int)

# 4. quantity_sign_corrected: negative quantity -> absolute value
negative_qty = df["quantity"] < 0
df.loc[negative_qty, "quantity"] = df["quantity"].abs()
df["quantity_sign_corrected"] = negative_qty.astype(int)

# 5. quantity_implausible: quantity far above any normal sale -> flagged, value kept
#    (valid sales have 1-5 units; no values between 6 and 1,027)
MAX_PLAUSIBLE_QUANTITY = 100
df["quantity_implausible"] = (df["quantity"] > MAX_PLAUSIBLE_QUANTITY).astype(int)

# 6. total_recalculated: total = quantity * unit_price, tax = total * tax_rate
#    (rows with quantity_missing keep their stored total, because there is nothing to compute from)
computed_total = (df["quantity"] * df["unit_price"]).round(2)
has_quantity = df["quantity"].notna()
total_differs = df["total_amount"].isna() | ((df["total_amount"] - computed_total).abs() > 0.01)
df.loc[has_quantity, "total_amount"] = computed_total # quantity_missing rows keep their stored total
df["tax_amount"] = (df["total_amount"] * df["tax_rate"]).round(2)
df["total_recalculated"] = (has_quantity & total_differs).astype(int)

# 7. discount_applied_corrected: discount_applied = discount_rate > 0
correct_discount = df["discount_rate"] > 0
stored_discount = df["discount_applied"].map({"true": True, "false": False})
df["discount_applied_corrected"] = (stored_discount != correct_discount).astype(int)
df["discount_applied"] = correct_discount.astype(int)

# quantity becomes an integer column that allows empty values
df["quantity"] = df["quantity"].astype("Int64")

# quick check
flag_columns = ["unit_price_inferred", "quantity_inferred", "quantity_missing", "discount_rate_invalid",
                "quantity_sign_corrected", "quantity_implausible", "total_recalculated",
                "discount_applied_corrected"]
print("Rows flagged per rule:")
for flag in flag_columns:
    print(f"  {flag}: {df[flag].sum()}")
print(f"  rows without any flag: {(df[flag_columns].sum(axis=1) == 0).sum()}")

# --- Step 5: build the dimensions ---
# Sort by time so that, per id, the last non-empty value is the most recent one (SCD type 1).
df = df.sort_values(["transaction_date", "transaction_time"])


def build_dimension(id_column, attribute_columns, key_column):
    """One row per id with the most recent non-empty value of each attribute,
    sorted by id, with a surrogate key starting at 1."""
    dim = df.groupby(id_column)[attribute_columns].last().reset_index()  # last() = most recent non-empty value per column (like COALESCE); rows with an empty id are dropped
    dim = dim.sort_values(id_column)
    dim.insert(0, key_column, range(1, len(dim) + 1))
    return dim


dim_store = build_dimension(
    "store_id",
    ["store_name", "store_location", "store_type", "store_size_sqm",
     "district_id", "district_name", "postal_code"],
    "store_key")

dim_product = build_dimension(
    "product_id",
    ["product_name", "product_category", "product_subcategory", "product_brand",
     "product_department", "supplier_id", "supplier_name", "base_price"],
    "product_key")
dim_product["product_department"] = dim_product["product_department"].fillna("unknown") # 5 products never have a department in any row, so last() can't fill it

dim_customer = build_dimension(
    "customer_id",
    ["customer_name", "customer_email", "customer_loyalty_status"],
    "customer_key")
dim_customer["customer_loyalty_status"] = dim_customer["customer_loyalty_status"].fillna("unknown")
unknown_customer = pd.DataFrame([{"customer_key": -1, "customer_id": -1, "customer_name": "unknown",
                                  "customer_email": "unknown", "customer_loyalty_status": "unknown"}])
dim_customer = pd.concat([unknown_customer, dim_customer], ignore_index=True)
dim_customer["customer_id"] = dim_customer["customer_id"].astype(int)

dim_sales_staff = build_dimension("sales_staff_id", ["sales_staff_name"], "sales_staff_key")

dim_promotion = build_dimension("promotion_id", ["promotion_name"], "promotion_key")
no_promotion = pd.DataFrame([{"promotion_key": -2, "promotion_id": -2, "promotion_name": "no promotion"}])
dim_promotion = pd.concat([no_promotion, dim_promotion], ignore_index=True)
dim_promotion["promotion_id"] = dim_promotion["promotion_id"].astype(int)

# dim_date: every calendar day between the first and the last sale, key YYYYMMDD
all_days = pd.date_range(df["transaction_date"].min(), df["transaction_date"].max(), freq="D")
dim_date = pd.DataFrame({
    "date_key": all_days.strftime("%Y%m%d").astype(int),
    "date": all_days.strftime("%Y-%m-%d"),
    "year": all_days.year,
    "month": all_days.month,
    "day": all_days.day,
    "weekday": all_days.day_name().str.lower(),
    "is_weekend": (all_days.day_of_week >= 5).astype(int),
})

# dim_dq_flags: one row per combination of flags that occurs in the data
dim_dq_flags = df[flag_columns].drop_duplicates().sort_values(flag_columns).reset_index(drop=True)
dim_dq_flags.insert(0, "dq_flags_key", range(1, len(dim_dq_flags) + 1))

dimensions = {
    "dim_date": dim_date, "dim_store": dim_store, "dim_product": dim_product,
    "dim_customer": dim_customer, "dim_sales_staff": dim_sales_staff,
    "dim_promotion": dim_promotion, "dim_dq_flags": dim_dq_flags,
}
print("Dimensions built:")
for name, dim in dimensions.items():
    print(f"  {name}: {len(dim)} rows")

# --- Step 6: build the fact table ---
# Rows without customer or promotion point to the special members.
df["customer_id"] = df["customer_id"].fillna(-1).astype(int)
df["promotion_id"] = df["promotion_id"].fillna(-2).astype(int)
df["date_key"] = df["transaction_date"].dt.strftime("%Y%m%d").astype(int)

# Replace each source id with the surrogate key of its dimension.
# A merge must never add or lose rows; if it does, a dimension has a duplicate or a missing id.
fact = df
expected_rows = len(fact)
merges = [
    (dim_store, ["store_id"], "store_key"),
    (dim_product, ["product_id"], "product_key"),
    (dim_customer, ["customer_id"], "customer_key"),
    (dim_sales_staff, ["sales_staff_id"], "sales_staff_key"),
    (dim_promotion, ["promotion_id"], "promotion_key"),
    (dim_dq_flags, flag_columns, "dq_flags_key"),
]
for dim, join_columns, key_column in merges:
    fact = fact.merge(dim[join_columns + [key_column]], on=join_columns, how="inner")
    assert len(fact) == expected_rows, f"merge on {join_columns} changed the number of rows"

fact_columns = [
    "transaction_id", "date_key", "store_key", "product_key", "customer_key",
    "sales_staff_key", "promotion_key", "dq_flags_key",
    "transaction_time", "transaction_status", "payment_method",
    "quantity", "unit_price", "discount_rate", "discount_applied",
    "total_amount", "tax_rate", "tax_amount",
]
fact_sales = fact[fact_columns]

# --- Step 7: load (idempotent: delete, then insert) ---
# The fact is deleted first and inserted last, so no foreign key ever points to a missing row.
conn.execute("DELETE FROM fact_sales")
for name in dimensions:
    conn.execute(f"DELETE FROM {name}")
for name, dim in dimensions.items():
    dim.to_sql(name, conn, if_exists="append", index=False)
fact_sales.to_sql("fact_sales", conn, if_exists="append", index=False)
conn.commit()

# --- Step 8: summary ---
print("Rows loaded:")
for table in ["raw_sales", *dimensions, "fact_sales"]:
    count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    print(f"  {table}: {count}")

# Close the connection
conn.close()