# Munich Retail Sales – Star Schema and ETL Pipeline

A flat CSV of retail sales from stores in Munich, modelled as a star schema and loaded into SQLite by a Python pipeline.

## Setup and run

Requirements: Python 3.10 or newer (tested with Python 3.10 + pandas 2.3 and Python 3.13 + pandas 3). The only package is pandas; SQLite comes with Python, so no database server is needed.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
# put the input file at data/munich_retail_sales_raw.csv (it is not in the repository)
python run_pipeline.py
```

The pipeline is idempotent: running it again gives the same result, without duplicates.

The schema can also be created on its own, without Python (empty tables only; needs the `sqlite3` command-line tool):

```bash
sqlite3 munich_retail.db < sql/schema.sql
```

### Connect to the database

The pipeline creates the database file `munich_retail.db` in the project root. To query it from the terminal:

```bash
sqlite3 munich_retail.db
```

or from Python: `sqlite3.connect("munich_retail.db")`.

SQLite only checks foreign keys when `PRAGMA foreign_keys = ON;` is set on the connection. The pipeline sets it.

## Project structure

```
data/              # input CSV (git-ignored)
sql/schema.sql     # creates the tables, keys and constraints (safe to run again)
run_pipeline.py    # the whole pipeline (single entry point)
requirements.txt   # pandas
```

## Pipeline

SQL defines the structure; Python does the ETL. `run_pipeline.py`:

1. runs `sql/schema.sql` (`CREATE TABLE IF NOT EXISTS`, so it can run many times);
2. reads the CSV as text and stores it unchanged in `raw_sales`;
3. excludes the test store (store 6) and drops `invoice_number` (see *Assumptions*); both remain in `raw_sales`;
4. cleans the data: types, text, and the data-quality rules (see *Data quality*);
5. builds the dimensions and the fact table in memory;
6. loads them: deletes the old rows (fact first, then dimensions) and inserts the new ones (dimensions first, then fact);
7. prints a summary: rows read and excluded, rows per flag, rows per table.

**Idempotent load.** Every run empties the model tables and fills them again, so rerunning never duplicates data. Rows are appended to the tables created by `schema.sql`, so its constraints apply to every load.

## Data model

### Why a star schema

The dimensions are small and independent, so one join per dimension keeps queries and BI tools simple. Snowflaking (e.g. separate district and supplier tables, which have their own ids in the data) is not worth the extra joins at this size.

### Grain

**One row in `fact_sales` = one product sold in one transaction (`transaction_id`).**

### Tables

| Table | Purpose |
|---|---|
| `fact_sales` | One row per sales line: measures (quantity, prices, discount, amounts, tax), keys to all dimensions, and the transaction's time, status and payment method. |
| `dim_date` | One row per calendar day from the first to the last sale, including days without sales. |
| `dim_store` | One row per store, with its district and postal code. |
| `dim_product` | One row per product, with category, brand, supplier and list price (`base_price`). |
| `dim_customer` | One row per customer, plus `-1` "unknown" for rows without a customer. |
| `dim_sales_staff` | One row per staff member. |
| `dim_promotion` | One row per promotion, plus `-2` "no promotion". |
| `dim_dq_flags` | Junk dimension: one row per combination of data-quality flags that occurs (see *Data quality*). |
| `raw_sales` | Auxiliary: the CSV exactly as delivered. Not part of the star schema. |

### Keys

- Dimensions have integer **surrogate keys** (`*_key`), numbered from 1 in the order of the source id, so a full reload gives the same keys. The source id stays as a `UNIQUE` column.
- **Special members** `-1` "unknown" customer and `-2` "no promotion" mean the fact's foreign keys are never NULL.
- `dim_date` uses the date as key (`YYYYMMDD`); `fact_sales` uses `transaction_id`.
- **Performance:** the fact's foreign keys are indexed, because every analysis joins or filters on them (SQLite indexes primary keys automatically, but not foreign keys). Indexes make inserts slightly slower, which suits a warehouse that is loaded rarely and queried often. At 30,458 rows the gain is small; at larger scale I would also partition the fact by date.

### ERD

```mermaid
erDiagram
    dim_date        ||--o{ fact_sales : date_key
    dim_store       ||--o{ fact_sales : store_key
    dim_product     ||--o{ fact_sales : product_key
    dim_customer    ||--o{ fact_sales : customer_key
    fact_sales }o--|| dim_sales_staff : sales_staff_key
    fact_sales }o--|| dim_promotion   : promotion_key
    fact_sales }o--|| dim_dq_flags    : dq_flags_key

    fact_sales {
        TEXT    transaction_id PK
        INTEGER date_key FK
        INTEGER store_key FK
        INTEGER product_key FK
        INTEGER customer_key FK
        INTEGER sales_staff_key FK
        INTEGER promotion_key FK
        INTEGER dq_flags_key FK
        TEXT    transaction_time
        TEXT    transaction_status
        TEXT    payment_method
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

## Assumptions about the data

Things I believe about the data but cannot prove from the CSV alone.

- **`transaction_id` is unique** (35,612 rows) and is the grain.
- **`invoice_number` does not identify a purchase:** in 5,057 of 5,416 multi-line invoices the lines belong to different customers. It is not loaded, so nobody groups unrelated lines into a basket.
- **Store 6 is test data:** "Imaginary Store", "Nowhere St. 123", −500 m², district 99 "Unknown", postal code 00000. Its 5,154 rows (about 20% of revenue) are excluded rather than flagged, because forgetting a filter would inflate every revenue figure.
- **Prices:** `unit_price = base_price * (1 - discount_rate)` (holds in every row where the price is present), `total_amount = quantity * unit_price`, and the total is net: `tax_amount = total_amount * tax_rate` (always 19%).
- **`discount_rate` is a fraction** between 0 and 1. Valid discounts are 0 (about 70% of sales) or 5–30%.
- **A negative quantity is a sign error, not a return:** returns are recorded with positive quantities, and 92% of the negative rows are completed sales.
- **Returns and cancellations stay in the fact table** with their `transaction_status`; revenue analyses should filter on it.
- **A missing customer becomes "unknown".** Most such rows look like guest purchases. 1,176 carry a known customer's name, but names and emails are not reliable identifiers here, so the id is not recovered.
- **A missing promotion means "no promotion"**, not an unknown one (75% of rows).
- **Dimensions are SCD type 1.** No attribute changes within the eight months, so each dimension keeps the most recent non-empty value per id (some attributes, e.g. email, are empty in some rows only). In production I would track attributes like loyalty status as SCD type 2.
- **No demographics:** the CSV has only name, email and loyalty status for customers.
- **Customers are not deduplicated:** some people have several ids, but merging by name would combine different people.

## Data quality

### Approach

1. The original data is kept unchanged in `raw_sales`.
2. The model tables contain only cleaned values.
3. A rule that changes a number, or marks a value as implausible, sets a **flag**. Flags live in the junk dimension `dim_dq_flags`; key 1 is "no flags".
4. Cosmetic changes (types, casing, formats) are not flagged.

### Rules and flags

Counts are rows in `fact_sales` (30,458) and match the summary the pipeline prints.

| Flag | Issue | Rule | Rows | % of rows |
|---|---|---|---|---|
| `unit_price_inferred` | Unit price missing or zero | `base_price * (1 - discount_rate)` | 99 | 0.3% |
| `quantity_inferred` | Quantity missing | `total_amount / unit_price`, when it is a whole number | 103 | 0.3% |
| `quantity_missing` | Quantity missing, ratio not whole | Quantity stays NULL; stored total kept | 3 | <0.1% |
| `discount_rate_invalid` | Discount of 100–200% (price zero or negative) | `discount_rate = 0`, `unit_price = base_price` | 328 | 1.1% |
| `quantity_sign_corrected` | Negative quantity | Absolute value | 171 | 0.6% |
| `quantity_implausible` | Quantity of 1,282–9,960 (valid sales: 1–5) | Flag only, value kept | 134 | 0.4% |
| `total_recalculated` | Stored total missing, or differs from `quantity * unit_price` by more than €0.01 (also after the rules above) | Recompute total and tax | 1,445 | 4.7% |
| `discount_applied_corrected` | `discount_applied` missing or contradicts `discount_rate` | `discount_rate > 0` | 1,603 | 5.3% |
| no flag | | | 27,268 | 89.5% |

**Order of the rules**, in three steps:

1. **Fill missing values** (`unit_price_inferred`, `quantity_inferred`): when one term of `unit_price = base_price * (1 - discount_rate)` or `total_amount = quantity * unit_price` is missing, it is solved from the other two.
2. **Fix wrong values** (`discount_rate_invalid`, `quantity_sign_corrected`) and mark implausible ones (`quantity_implausible`).
3. **Recompute derived values** from the corrected inputs (`total_recalculated`, `discount_applied_corrected`).

Missing values are filled first because the source computed the stored total from the stored price and quantity, even when these were wrong. Example: one row has a discount above 100% and no quantity; its stored total (−191.28) divided by its stored price (−63.76) gives 3. Fixing the discount first would change the price, and the quantity could no longer be recovered.

**Why recompute totals:** the stored totals that disagree are off by up to ±20% with no pattern (no link to promotions, stores or payment), while price and quantity agree with each other. In a real project I would confirm the source of truth with the business.

**Why use the list price for invalid discounts:** the real discount cannot be recovered, `base_price` is reliable, and valid discounts never exceed 30%, so the error is small and the rows stay usable.

### Implausible quantities

134 rows have 1,282 to 9,960 units, while all other sales have 1 to 5, with nothing in between. They are about 94% of the loaded revenue, so they must be filtered in revenue analyses (`WHERE quantity_implausible = 0`).

- They are not bulk purchases: they are spread evenly across all customers (about 0.5% of each one's purchases), stores, products and months.
- The value is kept and flagged, because the true quantity cannot be recovered.
- The threshold is a business rule, `MAX_PLAUSIBLE_QUANTITY = 100`, in the gap between 5 and 1,282. An IQR rule was rejected: with Q1 = 1 and Q3 = 2 it would flag normal sales and change from load to load.

Statistical outliers are not flagged: that threshold is the analyst's choice.

### Standardization (not flagged)

- All text is trimmed and lowercased, which merges casing variants (e.g. 9 spellings of the status become 3).
- Dates in three formats become `YYYY-MM-DD`; decimal ids (`8.0`) become integers; postal codes stay text.
- Emails with `#` instead of `@` are repaired.
- Missing descriptive attributes (e.g. department, loyalty status) become "unknown".

Some values that mean the same thing are merged into one (synonyms, a typo, a copy prefix). They are not flagged, but listed here so every merge can be traced:

| Column | Original value | Standardized value |
|---|---|---|
| `store_name` (store 1) | OEZ München | olympia einkaufszentrum |
| `supplier_name` (supplier 1) | DW GmbH | deutsche waren gmbh |
| `payment_method` | Mobil Zahlung | mobile zahlung |
| `product_name` (4 products) | Copy of Braun Makeup 2 | braun makeup 2 (prefix removed) |

### Using the data

Original values can be compared with cleaned ones by joining `raw_sales` and `fact_sales` on `transaction_id`.

Revenue queries should filter implausible quantities and, usually, non-completed sales. Example, revenue per store:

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

## What I'd do with more time

- **Confirm with the business** the source of truth for totals, the true quantities and discounts of flagged rows, and what `invoice_number` means.
- **Deduplicate customers** (record linkage on email and name).
- **Add tests** for unique keys, row counts and each rule, and split the script into extract, transform and load modules.
- **Enrich `dim_date`** with Bavarian public holidays, and add a time-of-day dimension.
- **Fix errors at the source** by sharing these findings with the owners of the source system.
