-- One row per calendar day from the first to the last sale date.
CREATE TABLE IF NOT EXISTS dim_date (
    date_key   INTEGER PRIMARY KEY,
    date       TEXT    NOT NULL UNIQUE CHECK (date(date) IS date),
    year       INTEGER NOT NULL,
    month      INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    day        INTEGER NOT NULL CHECK (day BETWEEN 1 AND 31),
    weekday    TEXT    NOT NULL CHECK (weekday IN ('monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday')),
    is_weekend INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

-- One row per store, including its district and postal code.
CREATE TABLE IF NOT EXISTS dim_store (
    store_key      INTEGER PRIMARY KEY,
    store_id       INTEGER NOT NULL UNIQUE,
    store_name     TEXT    NOT NULL,
    store_location TEXT    NOT NULL,
    store_type     TEXT    NOT NULL,
    store_size_sqm INTEGER NOT NULL CHECK (store_size_sqm > 0),
    district_id    INTEGER NOT NULL,
    district_name  TEXT    NOT NULL,
    postal_code    TEXT    NOT NULL CHECK (length(postal_code) = 5)
);

-- One row per product, with its category hierarchy, brand, supplier and list price.
CREATE TABLE IF NOT EXISTS dim_product (
    product_key         INTEGER PRIMARY KEY,
    product_id          INTEGER NOT NULL UNIQUE,
    product_name        TEXT    NOT NULL,
    product_category    TEXT    NOT NULL,
    product_subcategory TEXT    NOT NULL,
    product_brand       TEXT    NOT NULL,
    product_department  TEXT    NOT NULL,
    supplier_id         INTEGER NOT NULL,
    supplier_name       TEXT    NOT NULL,
    base_price          REAL    NOT NULL CHECK (base_price > 0)
);

-- One row per customer id, plus the member -1 "unknown" for guest purchases.
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key            INTEGER PRIMARY KEY,
    customer_id             INTEGER NOT NULL UNIQUE,
    customer_name           TEXT    NOT NULL,
    customer_email          TEXT    NOT NULL CHECK (customer_email LIKE '%@%' OR customer_email = 'unknown'),
    customer_loyalty_status TEXT    NOT NULL CHECK (customer_loyalty_status IN ('bronze', 'silber', 'gold', 'platin', 'unknown'))
);

-- One row per sales staff member.
CREATE TABLE IF NOT EXISTS dim_sales_staff (
    sales_staff_key  INTEGER PRIMARY KEY,
    sales_staff_id   INTEGER NOT NULL UNIQUE,
    sales_staff_name TEXT    NOT NULL
);

-- One row per promotion, plus the member -2 "no promotion".
CREATE TABLE IF NOT EXISTS dim_promotion (
    promotion_key  INTEGER PRIMARY KEY,
    promotion_id   INTEGER NOT NULL UNIQUE,
    promotion_name TEXT    NOT NULL
);

-- Junk dimension: one row per combination of data-quality flags that occurs in the data.
CREATE TABLE IF NOT EXISTS dim_dq_flags (
    dq_flags_key               INTEGER PRIMARY KEY,
    unit_price_inferred        INTEGER NOT NULL CHECK (unit_price_inferred IN (0, 1)),
    quantity_inferred          INTEGER NOT NULL CHECK (quantity_inferred IN (0, 1)),
    quantity_missing           INTEGER NOT NULL CHECK (quantity_missing IN (0, 1)),
    discount_rate_invalid      INTEGER NOT NULL CHECK (discount_rate_invalid IN (0, 1)),
    quantity_sign_corrected    INTEGER NOT NULL CHECK (quantity_sign_corrected IN (0, 1)),
    quantity_implausible       INTEGER NOT NULL CHECK (quantity_implausible IN (0, 1)),
    total_recalculated         INTEGER NOT NULL CHECK (total_recalculated IN (0, 1)),
    discount_applied_corrected INTEGER NOT NULL CHECK (discount_applied_corrected IN (0, 1)),
    UNIQUE (unit_price_inferred, quantity_inferred, quantity_missing, discount_rate_invalid,
            quantity_sign_corrected, quantity_implausible, total_recalculated, discount_applied_corrected)
);

-- One row per product sold in one transaction (grain: transaction_id).
CREATE TABLE IF NOT EXISTS fact_sales (
    transaction_id     TEXT    NOT NULL PRIMARY KEY,

    -- foreign keys to the dimensions
    date_key           INTEGER NOT NULL REFERENCES dim_date(date_key),
    store_key          INTEGER NOT NULL REFERENCES dim_store(store_key),
    product_key        INTEGER NOT NULL REFERENCES dim_product(product_key),
    customer_key       INTEGER NOT NULL REFERENCES dim_customer(customer_key),
    sales_staff_key    INTEGER NOT NULL REFERENCES dim_sales_staff(sales_staff_key),
    promotion_key      INTEGER NOT NULL REFERENCES dim_promotion(promotion_key),
    dq_flags_key       INTEGER NOT NULL REFERENCES dim_dq_flags(dq_flags_key),

    -- attributes of the transaction
    transaction_time   TEXT    NOT NULL CHECK (time(transaction_time) IS transaction_time),
    transaction_status TEXT    NOT NULL CHECK (transaction_status IN ('completed', 'canceled', 'returned')),
    payment_method     TEXT    NOT NULL CHECK (payment_method IN ('bargeld', 'kreditkarte', 'ec-karte', 'mobile zahlung', 'gutschein')),

    -- measures
    quantity           INTEGER CHECK (quantity > 0),          -- NULL allowed: rule quantity_missing
    unit_price         REAL    NOT NULL CHECK (unit_price > 0),
    discount_rate      REAL    NOT NULL CHECK (discount_rate >= 0 AND discount_rate < 1),
    discount_applied   INTEGER NOT NULL CHECK (discount_applied IN (0, 1)),
    total_amount       REAL    NOT NULL CHECK (total_amount > 0),
    tax_rate           REAL    NOT NULL CHECK (tax_rate BETWEEN 0 AND 1),
    tax_amount         REAL    NOT NULL CHECK (tax_amount >= 0)
);

-- Performance: SQLite indexes primary keys automatically, but not foreign keys.
-- Every analysis joins or filters the fact on these columns; the cost (slightly slower inserts)
-- suits a warehouse that is loaded rarely and queried often.
CREATE INDEX IF NOT EXISTS idx_fact_sales_date        ON fact_sales(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_store       ON fact_sales(store_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product     ON fact_sales(product_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer    ON fact_sales(customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_sales_staff ON fact_sales(sales_staff_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_promotion   ON fact_sales(promotion_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_dq_flags    ON fact_sales(dq_flags_key);
