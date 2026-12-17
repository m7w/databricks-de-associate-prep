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
    schemaEvolutionMode => 'rescue',
    unescapedQuoteHandling => 'RAISE_ERROR',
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

CREATE TEMPORARY VIEW customer_updates_clean (
    CONSTRAINT valid_customer_phone
    EXPECT (
        coalesce(operation, '') = 'DELETE'
        OR is_legacy
        OR is_valid_phone
    )
    ON VIOLATION DROP ROW,
    CONSTRAINT valid_customer_id
    EXPECT (customer_id IS NOT null)
    ON VIOLATION DROP ROW,
    CONSTRAINT valid_full_name
    EXPECT (coalesce(operation, '') = 'DELETE' OR full_name IS NOT null)
    ON VIOLATION DROP ROW,
    CONSTRAINT valid_address
    EXPECT (coalesce(operation, '') = 'DELETE' OR address IS NOT null)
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
    coalesce(process_date_ts, current_timestamp()) AS process_date
FROM STREAM customer_updates_validated;
