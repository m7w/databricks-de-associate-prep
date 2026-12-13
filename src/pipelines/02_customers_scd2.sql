CREATE OR REFRESH STREAMING TABLE customer_updates
AS
SELECT
    *,
    'r2' AS source,
    _metadata.file_name AS source_file,
    current_timestamp() AS ingested_at
FROM STREAM read_files(
    '${customers_source_path}',
    format => 'csv',
    header => true,
    inferColumnTypes => false,
    schemaEvolutionMode => 'addNewColumns',
    schemaHints => (
        'first_name STRING, last_name STRING, email STRING, ' ||
        'phone STRING, country_code STRING, customer_tier STRING'
    )
);

CREATE TEMPORARY VIEW customer_updates_validated
AS
SELECT
    customer_id,
    coalesce(
        nullif(trim(concat_ws(' ', first_name, last_name)), ''),
        name
    ) AS full_name,
    first_name,
    last_name,
    email,
    phone,
    country_code,
    address,
    customer_tier,
    source,
    operation,
    process_date,
    try_cast(process_date AS timestamp) AS process_date_ts,
    coalesce(phone RLIKE '^\\+[1-9][0-9]{0,2}-[0-9-]{6,15}$', false)
        AS is_valid_phone,
    (try_cast(process_date AS timestamp) IS NOT null) AS is_valid_process_date,
    (phone IS null AND first_name IS null AND name IS NOT null) AS is_legacy
FROM STREAM customer_updates;

CREATE OR REFRESH STREAMING TABLE customer_updates_clean (
    CONSTRAINT valid_customer_phone
    EXPECT (
        operation = 'DELETE'
        OR is_valid_phone
        OR is_legacy
    )
    ON VIOLATION DROP ROW,
    CONSTRAINT valid_process_date
    EXPECT (is_valid_process_date)
    ON VIOLATION DROP ROW
)
AS
SELECT
    * EXCEPT (
        process_date,
        process_date_ts
    ),
    process_date_ts AS process_date
FROM STREAM customer_updates_validated;

CREATE OR REFRESH STREAMING TABLE customer_updates_quarantine
AS
SELECT
    * EXCEPT (
        process_date_ts, is_valid_phone, is_valid_process_date, is_legacy
    ),
    CASE
        WHEN NOT is_valid_process_date THEN 'Invalid process date'
        WHEN phone IS null THEN 'Missing phone number'
        ELSE 'Invalid phone format'
    END AS quarantine_reason,
    current_timestamp() AS quarantined_at
FROM STREAM customer_updates_validated
WHERE
    (coalesce(operation, '') != 'DELETE' AND NOT (is_valid_phone OR is_legacy))
    OR NOT is_valid_process_date
;

CREATE OR REFRESH STREAMING TABLE customers;

CREATE FLOW customers_scd2_flow AS
AUTO CDC INTO customers
FROM STREAM customer_updates_clean
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY process_date
COLUMNS * EXCEPT (operation, is_valid_phone, is_valid_process_date, is_legacy)
STORED AS SCD TYPE 2;
