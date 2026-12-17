# Munich Retail Sales – Dimensional Model and ETL Pipeline

Solution to the Junior Data Engineer coding challenge: a flat, denormalized CSV of retail sales from stores in Munich is modelled as a star schema and loaded into SQLite by a Python pipeline.

## Setup and run

Requirements: Python 3.11 or newer (tested with 3.13). The only package is pandas (see `requirements.txt`); SQLite comes with Python, so no database server is needed.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
# put the input file at data/munich_retail_sales_raw.csv
python run_pipeline.py
```

The pipeline is idempotent: running it again rebuilds the same tables without duplicating data.

### Connect to the database

The pipeline creates the SQLite database file `munich_retail.db` in the project root (it is not committed; run the pipeline to create it).

```bash
sqlite3 munich_retail.db
```

Any SQLite client also works (DB Browser for SQLite, the VS Code SQLite extension, DBeaver), as does Python: `sqlite3.connect("munich_retail.db")`.

Note: SQLite only enforces foreign keys when `PRAGMA foreign_keys = ON;` is set on the connection. The pipeline sets it; set it yourself if you load data manually.

## Project structure

```
data/                  # input CSV (git-ignored)
sql/schema.sql         # idempotent DDL
run_pipeline.py        # the whole pipeline: extract, clean, transform, load (single entry point)
requirements.txt       # Python dependencies (pandas)
README.md              # this document
```

## Pipeline

- **SQL defines the structure.** `sql/schema.sql` creates the empty tables with their data types, primary and foreign keys and constraints. It uses `CREATE TABLE IF NOT EXISTS`, so it can run many times.
- **Python does the ETL.** `run_pipeline.py`:
  1. runs the schema script;
  2. reads the CSV and stores it unchanged in `raw_sales`;
  3. excludes the test store (store 6, 5,154 rows; see *Assumptions*) before any cleaning, so that all data-quality rules and counts refer to real sales only;
  4. cleans the data with pandas (see *Data quality*);
  5. builds the dimension and fact tables and inserts them into the tables created by the schema script;
  6. prints a summary: rows read, rows excluded, counts per data-quality flag and rows loaded per table (see *Pipeline output*).
- **Idempotent load.** Each run empties the model tables (fact first, then dimensions) and inserts the new data (dimensions first, then fact), so running it again gives the same result without duplicates. Data is inserted into the existing tables (`to_sql(if_exists="append")`), so the constraints from the schema script are always enforced.
- `raw_sales` is the only table created directly by pandas: it is a raw copy of the CSV, outside the dimensional model.

## Data model

### Why a star schema

The dimensions (store, product, customer, staff, promotion, date) are small and independent, so denormalizing them keeps queries simple (one join per dimension) and works well with BI tools such as Power BI. I considered snowflaking attributes that could be shared (e.g. location), but at this data size the extra joins are not worth it.

### Grain

**One row in `fact_sales` = one product sold in one transaction (`transaction_id`).**

### Tables

| Table | Purpose |
|---|---|
| `fact_sales` | One row per sales line: the measures (quantity, prices, discount, amounts, tax) and the keys to all dimensions. Transaction status, payment method and time are attributes of the transaction and stay in the fact table. |
| `dim_store` | One row per store, including its district and postal code (each store has exactly one district and postal code; a district has several stores). |
| `dim_product` | One row per product, including category hierarchy, brand, supplier (each product comes from exactly one supplier) and list price `base_price`. |
| `dim_customer` | One row per customer id, plus the member `-1` "unknown" for rows without `customer_id`. |
| `dim_sales_staff` | One row per sales staff member. |
| `dim_promotion` | One row per promotion, plus the member `-2` "no promotion". |
| `dim_date` | One row per calendar day from the first to the last sale (also days without sales), with year, month, weekday and weekend flag. |
| `dim_dq_flags` | Junk dimension with the data-quality flags (see *Data quality*). |
| `raw_sales` | Auxiliary: the CSV exactly as delivered. Not part of the star schema. |

### Keys

- **Surrogate keys** (`*_key`, INTEGER) are the primary keys of the dimensions. They are assigned by sorting on the source id and numbering from 1, so a full reload always produces the same keys. The source id is kept in the dimension as a `UNIQUE` natural key.
- **Special members** have negative keys: `-1` = "unknown" (customer), `-2` = "no promotion". They use the same negative value as source id (`customer_id = -1`, `promotion_id = -2`), so the source id column is never NULL either. Fact foreign keys are never NULL.
- `dim_date` uses the date as key in the form `YYYYMMDD` (e.g. `20250131`).
- `fact_sales` uses `transaction_id` (unique in the source) as primary key.
- **Safeguard:** after building each dimension the pipeline checks that the source id is unique (the `UNIQUE` constraint enforces it again in the database), and that the number of fact rows does not change after each join. If a source id ever had conflicting attributes, the pipeline stops with a clear error instead of loading duplicated rows.
- District attributes are part of `dim_store`: each store is one physical location. A new branch would be a new store row; a store that moved would get a new version (SCD type 2).

### ERD

```mermaid
erDiagram
    dim_date        ||--o{ fact_sales : date_key
    dim_store       ||--o{ fact_sales : store_key
    dim_product     ||--o{ fact_sales : product_key
    dim_customer    ||--o{ fact_sales : customer_key
    dim_sales_staff ||--o{ fact_sales : sales_staff_key
    dim_promotion   ||--o{ fact_sales : promotion_key
    dim_dq_flags    ||--o{ fact_sales : dq_flags_key

    fact_sales {
        TEXT    transaction_id PK
        INTEGER date_key FK
        TEXT    transaction_time
        TEXT    transaction_status
        TEXT    payment_method
        INTEGER store_key FK
        INTEGER customer_key FK
        INTEGER product_key FK
        INTEGER sales_staff_key FK
        INTEGER promotion_key FK
        INTEGER dq_flags_key FK
        INTEGER quantity
        REAL    unit_price
        REAL    discount_rate
        INTEGER discount_applied
        REAL    total_amount
        REAL    tax_rate
        REAL    tax_amount
    }
    dim_store {
        INTEGER store_key PK
        INTEGER store_id UK
        TEXT    store_name
        TEXT    store_location
        TEXT    store_type
        INTEGER store_size_sqm
        INTEGER district_id
        TEXT    district_name
        TEXT    postal_code
    }
    dim_product {
        INTEGER product_key PK
        INTEGER product_id UK
        TEXT    product_name
        TEXT    product_category
        TEXT    product_subcategory
        TEXT    product_brand
        TEXT    product_department
        INTEGER supplier_id
        TEXT    supplier_name
        REAL    base_price
    }
    dim_customer {
        INTEGER customer_key PK
        INTEGER customer_id UK
        TEXT    customer_name
        TEXT    customer_email
        TEXT    customer_loyalty_status
    }
    dim_sales_staff {
        INTEGER sales_staff_key PK
        INTEGER sales_staff_id UK
        TEXT    sales_staff_name
    }
    dim_promotion {
        INTEGER promotion_key PK
        INTEGER promotion_id UK
        TEXT    promotion_name
    }
    dim_date {
        INTEGER date_key PK
        TEXT    date
        INTEGER year
        INTEGER month
        INTEGER day
        TEXT    weekday
        INTEGER is_weekend
    }
    dim_dq_flags {
        INTEGER dq_flags_key PK
        INTEGER unit_price_inferred
        INTEGER quantity_inferred
        INTEGER quantity_missing
        INTEGER discount_rate_invalid
        INTEGER quantity_sign_corrected
        INTEGER quantity_implausible
        INTEGER total_recalculated
        INTEGER discount_applied_corrected
    }
```

`raw_sales` (the unchanged CSV) is not shown: it is an auxiliary table outside the model.

### Design notes

- `base_price` is the list price and is an attribute of `dim_product`: it is constant per product (46 values for 46 products). The price actually paid (`unit_price`, after discount) is a measure of the sale and stays in the fact table. If list prices change in future loads, `dim_product` would get a new version (SCD type 2), like any other attribute.
- `transaction_status`, `payment_method` and `transaction_time` are low-cardinality attributes of the transaction and are stored directly in the fact table instead of separate dimensions.

`raw_sales` is an auxiliary table holding the CSV exactly as delivered (loaded before any cleaning). It is not part of the star schema.

## Assumptions about the data

Things I believe about the data but cannot prove from the CSV alone. If one of them is wrong, the related rule or table changes. Based on an exploratory analysis of the CSV (35,612 rows, 38 columns, no duplicate rows).

### Grain and identifiers

- `transaction_id` is unique and identifies one product sold in one transaction; this is the grain of the fact table.
- `invoice_number` does not identify a purchase: there is no clear logic behind it. In 5,057 of the 5,416 invoices with more than one line, the lines belong to different customers, and most of them also to different stores and dates. **It is therefore not loaded into the star schema**, so that nobody groups unrelated lines into one "basket". The original value remains available in `raw_sales`.

### Test data

- **Store 6 is a test store, not a real one**, and its 5,154 rows (14.5% of all rows, about 20% of revenue) are excluded from the star schema. Every attribute points to dummy data: name "Imaginary Store", address "Nowhere St. 123", size −500 m², district 99 "Unknown" and postal code 00000. None of the other 5 stores shows any of these signs: they all have real Munich names and addresses, a positive size, a valid district and a Munich postal code.
- Keeping store 6 would inflate every revenue figure by about 20%. It is excluded rather than flagged: a flag works for real sales whose values were corrected, because forgetting to filter it does not distort the result, but forgetting to filter a test store would, and the store would also appear in every store list and BI filter. The rows remain available in `raw_sales`, e.g. for IT/QA teams who want to monitor test data in the source (`WHERE store_id = 6`).

### Prices, discounts, tax and totals

- `unit_price` is the price after discount: `unit_price = base_price * (1 - discount_rate)` holds in all 35,491 rows where `unit_price` is present. A missing or zero `unit_price` (122 rows, 0.3%) is therefore recalculated with this formula; `base_price` and `discount_rate` are present in all of these rows (see rule `unit_price_inferred`).
- `total_amount` is `quantity * unit_price` (inferred from the data; the formula was not given).
- When `total_amount` and its inputs disagree, `quantity` and `unit_price` are more reliable than the stored `total_amount` (see rule `total_recalculated`).
- `total_amount` is net. Tax is added on top: `tax_amount = total_amount * tax_rate`, and `tax_rate` is always 19%. When `total_amount` is recalculated, `tax_amount` is recalculated with it, so the two always stay consistent.
- `discount_rate` is a fraction of the list price (0.15 = 15%), so it must lie between 0 and 1. A discount of 100% would mean the item was given away; this does not fit a sales record, so 100% or more is treated as invalid. Valid discounts are 0 (about 70% of sales) or between 5% and 30%. In 373 rows (1.0%) `discount_rate` is 100% to 200%, which makes `unit_price` zero or negative and the total negative. The real discount cannot be recovered, but `base_price` is reliable, so these rows are kept with no discount (`discount_rate = 0`, `unit_price = base_price`) and flagged (see rule `discount_rate_invalid`). The error is bounded: valid discounts never exceed 30%.
- Apart from these rows, `discount_rate` is the reliable source for discounts, because it is consistent with the prices in every row. `discount_applied` is not: 257 rows have `discount_applied = False` although `discount_rate > 0` (there are no rows with `True` and no discount). It is therefore recalculated as `discount_rate > 0` (see rule `discount_applied_corrected`).

### Quantity

- A negative `quantity` is a sign error, not a return. 190 rows (0.5%) have a quantity of −1 to −5. They are spread evenly across stores, staff, categories and months; 176 of them are "Completed" sales; returns in this dataset are recorded with a positive quantity; and the values mirror the normal range of 1 to 5 units. The quantity is therefore made positive (see rule `quantity_sign_corrected`).
- A missing `quantity` can be recovered from the stored total: 121 rows have no quantity but do have `total_amount` and `unit_price`, and in 118 of them `total_amount / unit_price` is a whole number. Validated on rows with a known quantity: when this ratio is a whole number, it matches the recorded quantity in 33,970 of 33,971 cases. In the other 3 rows the ratio is not a whole number (probably the noise in `total_amount`), so the quantity stays empty (see rules `quantity_inferred` and `quantity_missing`).

### Missing values and special members

- Rows without `customer_id` (8,380 rows, 23.5%) point to the "unknown" customer. Most look like purchases by customers without an account (guest purchases), but 1,176 of the loaded rows carry the name of a known customer. Their id is not recovered: names and emails are not reliable identifiers here (some emails belong to more than one id, see *Customers*), so this would require the customer deduplication listed under *What I'd do with more time*.
- A missing `promotion_id`/`promotion_name` means that no promotion was applied, not that the promotion is unknown. These rows point to the "no promotion" member (key `-2`). This affects 22,871 of the 30,458 rows loaded (75.1%). `promotion_id` and `promotion_name` are always missing together, which fits a deliberate "no promotion" rather than random data loss. Promotions and discounts are independent: 6,923 rows without a promotion have a discount, and most promotion rows have none, so a discount alone does not imply a missing promotion.
- Other missing keys and descriptive attributes mean "unknown": missing keys point to an "unknown" dimension member (key `-1`), and missing text attributes become "unknown". Missing numeric values follow the rules in *Data quality*.

### Returns and cancellations

- Returned and canceled sales (2,166 rows, 6.1%) stay in the fact table with their `transaction_status`. They are not removed or made negative, because each such row is the sale itself, not a separate return record. Revenue analyses should filter on `transaction_status`.

### Dimension attributes and history

- When an id has several name variants, they refer to the same entity; the dimension keeps the most complete name, not the abbreviation.
- Each dimension row takes, per id, the **most recent non-empty value** of each attribute (by transaction date and time). This matters because some attributes are empty in some rows only: e.g. `customer_email` is missing in 1,187 rows of customers whose email is known from other rows.
- Within the observed period (Oct 2024 – May 2025, about 8 months), no dimension attribute changes: each store, product, customer, district, promotion and staff member has one set of attributes, apart from spelling variants. Each id therefore has a single version, and the dimensions are loaded as SCD type 1. This is an observation for this load, not a claim that attributes never change: with incremental loads in production, I would track attributes that are likely to change (e.g. `customer_loyalty_status`) as SCD type 2. The surrogate keys already allow this.

### Customers

- The challenge mentions customer demographics, but the CSV contains only name, email and loyalty status: there are no demographic attributes (age, gender, address). The store's district describes where the sale happened, not where the customer lives, so it is not used as customer information. `dim_customer` therefore has no demographic columns.
- Customers are not deduplicated. Each `customer_id` has exactly one name, but some people appear under more than one id (same email, sometimes with `#` instead of `@`), and some ids that share a name belong to different people. Merging by name would combine different people.

## Data quality

### Approach

1. **Original data is kept.** The CSV is loaded unchanged into `raw_sales` before any cleaning.
2. **The fact and dimension tables contain only cleaned values.**
3. **Row-level flags.** Rules that change a number or the meaning of a row are recorded as flags. Because one row can have several flags, they are stored in a junk dimension `dim_dq_flags`: one row per combination of flags that occurs in the data, with one True/False column per flag. The fact table has a single foreign key `dq_flags_key`; the combination with no flags means the row is unchanged.
4. **Standardization.** Changes that do not alter a value's meaning (types, casing, formats) are not flagged; they are listed in *Cleaning by column*. Values that are merged into one category appear in *Value mappings*.
5. **No data is dropped or flagged because it looks unusual.** Flags mark only what the pipeline changed or what breaks a business rule (e.g. an implausible quantity). Statistical outliers are kept as they are (see *Outliers*). The only excluded rows are the test store's.

### Issues and rules

| Column | Issue | Rule | Flag | Rows affected |
|---|---|---|---|---|
| `unit_price` | Missing or zero | `unit_price = base_price * (1 - discount_rate)` | `unit_price_inferred` | 122 (0.3%) |
| `total_amount`, `tax_amount` | Stored total ≠ `quantity * unit_price` (difference > €0.01, i.e. more than rounding) | Recompute both from the inputs | `total_recalculated` | 1,016 (2.9%) |
| `total_amount`, `tax_amount` | Stored total missing | Compute both from the inputs | `total_recalculated` | 102 (0.3%) |
| `discount_applied` | `False` although `discount_rate > 0` | Recalculate as `discount_rate > 0` | `discount_applied_corrected` | 257 (0.7%) |
| `discount_applied` | Missing | Calculate as `discount_rate > 0` | `discount_applied_corrected` | 1,756 (4.9%) |
| `quantity` | Missing, and `total_amount / unit_price` is a whole number | `quantity = round(total_amount / unit_price)` | `quantity_inferred` | 118 (0.3%) |
| `quantity` | Missing, and the ratio is not a whole number | Quantity stays NULL; the stored `total_amount` is kept | `quantity_missing` | 3 (<0.1%) |
| `discount_rate`, `unit_price` | Discount of 100% or more (100%–200%), giving a zero or negative price | `discount_rate = 0`, `unit_price = base_price`; total recalculated | `discount_rate_invalid` | 373 (1.0%) |
| `quantity` | Implausibly large (1,028 to 9,963 units; valid sales have 1–5, no values in between) | Flag only, value kept; threshold `MAX_PLAUSIBLE_QUANTITY = 100` | `quantity_implausible` | 164 (0.5%) |
| `quantity` | Negative value (−1 to −5) in sales that are not returns | Take the absolute value, before recalculating `total_amount` | `quantity_sign_corrected` | 190 (0.5%) |

Percentages refer to all 35,612 rows of the CSV, before store 6 is excluded; the fact table has 30,458 rows. One row can match several rules (e.g. a negative quantity also changes the total), so the final counts per flag come from the pipeline, which prints a summary with the same flag names at the end.

Order of the rules in the pipeline: `unit_price_inferred` → `quantity_inferred` → `discount_rate_invalid` → `quantity_sign_corrected` → `quantity_implausible` → `total_recalculated` → `discount_applied_corrected`. Missing inputs are filled first from the stored values (which are consistent with each other), then wrong values are fixed, then totals are recalculated.

### Pipeline output (loaded data)

The pipeline prints the counts below at the end of each run, with the same flag names. They refer to the 30,458 rows in `fact_sales` (store 6 excluded), so they differ from the CSV-wide counts above; `total_recalculated` also includes the 327 loaded rows whose total changed because of `discount_rate_invalid`.

| Flag | Rows in `fact_sales` | Share |
|---|---|---|
| `unit_price_inferred` | 99 | 0.3% |
| `quantity_inferred` | 103 | 0.3% |
| `quantity_missing` | 3 | 0.0% |
| `discount_rate_invalid` | 328 | 1.1% |
| `quantity_sign_corrected` | 171 | 0.6% |
| `quantity_implausible` | 134 | 0.4% |
| `total_recalculated` | 1,445 | 4.7% |
| `discount_applied_corrected` | 1,603 | 5.3% |
| no flag (unchanged rows) | 27,268 | 89.5% |

`dim_dq_flags` has 25 rows (the flag combinations that occur). Rows loaded per table: `fact_sales` 30,458; `dim_date` 211; `dim_store` 5; `dim_product` 46; `dim_customer` 35 (34 customers + "unknown"); `dim_sales_staff` 10; `dim_promotion` 6 (5 promotions + "no promotion"); `raw_sales` 35,612.

Example: revenue per store of completed sales, without implausible quantities:

```sql
SELECT s.store_name, ROUND(SUM(f.total_amount), 2) AS revenue
FROM fact_sales f
JOIN dim_store    s ON s.store_key    = f.store_key
JOIN dim_dq_flags q ON q.dq_flags_key = f.dq_flags_key
WHERE f.transaction_status = 'completed'
  AND q.quantity_implausible = 0
GROUP BY s.store_name
ORDER BY revenue DESC;
```

#### Why `total_amount` is recalculated

2.9% of rows (1,016 of 35,612) have a stored `total_amount` that differs from `quantity * unit_price` by more than one cent, so the difference is not rounding. The difference is always within ±20% of the recalculated value and shows no clear pattern, which looks like random noise in the stored total. There is no evident link between the mismatches and specific promotions: the mismatch rate is similar with and without a promotion and across the 5 promotions. In 972 of the 1,016 rows, unit price is within 2 SD (log scale) of the distribution in the consistent rows, about the rate expected for normal data, so the inputs look reliable and the stored total does not.

**Decision:** recompute `total_amount` (and `tax_amount`) from the inputs for all rows, so the measures are internally consistent; affected rows are flagged `total_recalculated`. Original values remain available in `raw_sales`. In a real project I would confirm the source of truth with the business.

### Excluded rows

| Rows | Reason | Where they remain |
|---|---|---|
| 5,154 (14.5%), all rows of store 6 | Test store (see *Assumptions → Test data*) | `raw_sales` |

### Cleaning by column

All text columns are trimmed and lowercased. This unifies casing variants (e.g. `Completed` / `COMPLETED` / `completed`) and prevents new variants from creating duplicate categories in the future. The cost is readability (e.g. "hugo boss"); a display name could be added to the dimensions or handled in the BI layer. Amounts are stored as `REAL` rounded to 2 decimals.

| Column | Final type | Cleaning |
|---|---|---|
| `transaction_id` | TEXT | none (unique natural key) |
| `invoice_number` | — | not loaded into the star schema (see *Assumptions*) |
| `transaction_date` | DATE (ISO text) | 3 input formats (`YYYY-MM-DD`, `MM-DD-YYYY`, `DD/MM/YYYY`) converted to `YYYY-MM-DD` |
| `transaction_time` | TEXT (`HH:MM:SS`) | none |
| `transaction_status` | TEXT | trim + lower (9 spellings → 3 values) |
| `store_id` | INTEGER | store 6 excluded |
| `store_name` | TEXT | trim + lower; mapping (see below) |
| `store_location` | TEXT | trim + lower |
| `store_type` | TEXT | trim + lower (12 spellings → 4 values) |
| `store_size_sqm` | INTEGER | none (the negative value belonged to store 6) |
| `district_id` | INTEGER | none (district 99 belonged to store 6) |
| `district_name` | TEXT | trim + lower |
| `postal_code` | TEXT (5 digits) | kept as text so leading zeros are not lost |
| `customer_id` | INTEGER | decimal (`8.0`) → integer; missing → "unknown" customer |
| `customer_name` | TEXT | trim + lower; missing → "unknown" |
| `customer_email` | TEXT | trim + lower; `#` → `@` (2,367 rows, 3 customers; repairs the address, does not merge customers) |
| `customer_loyalty_status` | TEXT | trim + lower; missing → "unknown" (see below) |
| `product_id` | INTEGER | none |
| `product_name` | TEXT | trim + lower; prefix "Copy of " removed (see below) |
| `product_category` | TEXT | trim + lower |
| `product_subcategory` | TEXT | trim + lower |
| `product_brand` | TEXT | trim + lower |
| `product_department` | TEXT | trim + lower; missing → "unknown" (see below) |
| `supplier_id` | INTEGER | none |
| `supplier_name` | TEXT | trim + lower; mapping (see below) |
| `quantity` | INTEGER | rules `quantity_inferred`, `quantity_sign_corrected`, `quantity_missing`, `quantity_implausible` |
| `unit_price` | REAL | rule `unit_price_inferred` |
| `base_price` | REAL | none |
| `discount_rate` | REAL | rule `discount_rate_invalid` |
| `discount_applied` | INTEGER (0/1) | rule `discount_applied_corrected` |
| `total_amount` | REAL | rule `total_recalculated` |
| `tax_rate` | REAL | none (always 0.19) |
| `tax_amount` | REAL | recalculated with `total_amount` |
| `payment_method` | TEXT | trim + lower; mapping (see below) |
| `sales_staff_id` | INTEGER | none |
| `sales_staff_name` | TEXT | trim + lower |
| `promotion_id` | INTEGER | decimal (`5.0`) → integer; missing → "no promotion" member |
| `promotion_name` | TEXT | trim + lower; missing → "no promotion" |

### Value mappings (merged categories)

Applied after lowercasing.

| Column | Original value | Standardized value |
|---|---|---|
| `store_name` (store 1) | OEZ München | olympia einkaufszentrum |
| `supplier_name` (supplier 1) | DW GmbH | deutsche waren gmbh |
| `payment_method` | Mobil Zahlung (all casings) | mobile zahlung |
| `product_name` (products 15, 18, 28, 32) | Copy of <name> | <name> (prefix removed, lowercased) |

### Missing attributes that cannot be filled (not flagged)

- `product_department` is missing for 5 of 46 products in all their rows (3,393 rows, 9.5%), so it cannot be filled from other rows; these products get "unknown". For the other 41 products the department is always the same (32,219 rows).
- `customer_loyalty_status` is missing in 9,601 rows (27.0%): 7,123 are guest purchases, and 2,478 belong to 3 customers who never have a status. Both become "unknown". For the other 31 customers the status is always the same (24,754 rows).

### Outliers (not flagged)

No *statistical* outlier flag is applied: the right threshold depends on the analysis, so the data consumer should choose it. Values that are not plausible for the business are different and are flagged: see `quantity_implausible` below. Outliers are assumed to be real until proven otherwise. For reference, the EDA found 44 rows whose unit price is beyond 2 SD (log scale) of the overall distribution; a domain expert should review them.

### Implausible quantities (`quantity_implausible`)

164 rows (0.5%) have a quantity of 1,028 to 9,963 units, while all other sales have 1 to 5 units and no value lies in between. In the loaded data these rows are about 94% of the revenue, so any unfiltered sum would mostly measure them.

- They are not bulk or B2B purchases: they are spread evenly across all customers (about 0.5% of each customer's purchases, next to hundreds of normal ones), all five retail stores, almost all products and all months, with the same share of discounts and statuses as other sales.
- The stored `total_amount` matches the large quantity in about 95% of these rows, so the total cannot be used to recover the true quantity.
- **Decision:** keep the value and flag it. Analyses of revenue should filter with `WHERE quantity_implausible = 0` (via `dim_dq_flags`).
- **Threshold:** a business rule, `MAX_PLAUSIBLE_QUANTITY = 100`, set in the empty gap between 5 and 1,028 (any value there gives the same result). An IQR rule was rejected: with Q1 = 1 and Q3 = 2 the IQR is so small that 2 × IQR would flag normal sales of 5 units, and the threshold would change from load to load. In production I would agree the value with the business.

### Original values are preserved

Every cleaned value can be compared with the original one. Example for `total_amount`:

```sql
SELECT r.transaction_id,
       r.total_amount AS original_total,
       f.total_amount AS cleaned_total
FROM raw_sales r
JOIN fact_sales   f ON f.transaction_id = r.transaction_id
JOIN dim_dq_flags q ON q.dq_flags_key   = f.dq_flags_key
WHERE q.total_recalculated = 1;
```

## What I'd do with more time

- **Customer deduplication**: record linkage on the repaired email and the name to merge ids that belong to the same person.
- **Time dimension**: a `dim_time` (e.g. hour, part of day, business hours) to analyse sales by time of day; for now the time is kept as an attribute of the fact table.
- **Public holidays**: add Bavarian public holidays to the date dimension (needs an external calendar), to separate working days from holidays.
- **Meaning of `invoice_number`**: clarify with the business what it represents.
- **Source of truth for amounts**: confirm with the business whether the stored `total_amount` or its inputs are correct, and recover the true quantity and discount of the rows flagged `quantity_implausible` and `discount_rate_invalid`.
- **Data-quality log**: add a separate `dq_issues` table (one row per issue: row id, column, rule, original value, new value) and automated tests (e.g. unique keys, no orphan foreign keys, as dbt tests would do).
- **Prevent errors at the source**: feed the data-quality findings back to the owners of the source system, so that errors are prevented where the data is created (e.g. quantity must be positive and present, unit price required, a single spelling per category).
- **Evidence notebook**: a clean, reproducible analysis notebook with the code behind each finding and assumption in this README.
