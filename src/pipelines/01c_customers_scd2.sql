CREATE OR REFRESH STREAMING TABLE customer_updates_quarantine;

CREATE FLOW r2_quarantine_flow AS
INSERT INTO customer_updates_quarantine BY NAME
SELECT
    * EXCEPT (
        process_date_ts, is_valid_phone, is_valid_process_date, is_legacy
    ),
    CASE
        WHEN customer_id IS null THEN 'Missing customer_id'
        WHEN coalesce(operation, '') != 'DELETE' AND full_name IS null THEN 'Missing full_name'
        WHEN coalesce(operation, '') != 'DELETE' AND address IS null THEN 'Missing address'
        WHEN coalesce(operation, '') != 'DELETE' AND NOT is_valid_process_date THEN 'Invalid process date'
        WHEN coalesce(operation, '') != 'DELETE' AND phone IS null THEN 'Missing phone number'
        ELSE 'Invalid phone format'
    END AS quarantine_reason,
    current_timestamp() AS quarantined_at
FROM STREAM customer_updates_validated
WHERE
    coalesce(operation, '') != 'DELETE'
    AND (
        full_name IS null
        OR address IS null
        OR NOT is_valid_process_date
        OR NOT (is_valid_phone OR is_legacy)
    );

CREATE FLOW sf_quarantine_flow AS
INSERT INTO customer_updates_quarantine BY NAME
SELECT
    * EXCEPT (
        is_valid_phone, process_date
    ),
    CASE
        WHEN phone IS null THEN 'Missing phone number'
        ELSE 'Invalid phone format'
    END AS quarantine_reason,
    cast(process_date AS STRING) AS process_date,
    current_timestamp() AS quarantined_at
FROM STREAM contacts_validated
WHERE
    operation != 'DELETE'
    AND NOT is_valid_phone;

CREATE OR REFRESH STREAMING TABLE customers;

CREATE FLOW customers_r2_scd2_flow AS
AUTO CDC INTO customers
FROM STREAM customer_updates_clean
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY process_date
COLUMNS * EXCEPT (operation, is_valid_phone, is_valid_process_date, is_legacy)
STORED AS SCD TYPE 2;

CREATE FLOW contacts_sf_scd2_flow AS
AUTO CDC INTO customers
FROM STREAM contacts_clean
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY process_date
COLUMNS * EXCEPT (operation, is_valid_phone)
STORED AS SCD TYPE 2;
