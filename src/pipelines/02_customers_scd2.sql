CREATE OR REFRESH STREAMING TABLE customer_updates
AS
SELECT
    * EXCEPT (process_date),
    CAST(process_date AS TIMESTAMP) AS process_date,
    'r2' AS source
FROM STREAM READ_FILES(
    '${customers_source_path}',
    format => 'csv',
    header => true,
    schemaevolutionmode => 'addNewColumns'
);

CREATE OR REFRESH STREAMING TABLE customer_updates_clean (
    CONSTRAINT valid_customer_phone
    EXPECT (
        operation = 'DELETE' OR phone RLIKE '^\\+[1-9][0-9]{0,2}-[0-9-]{6,11}$'
    )
    ON VIOLATION DROP ROW
)
AS
SELECT *
FROM STREAM customer_updates;

CREATE OR REFRESH STREAMING TABLE customer_updates_quarantine
AS
SELECT
    *,
    CASE
        WHEN phone IS null THEN 'Missing phone number'
        ELSE 'Invalid phone format'
    END AS quarantine_reason,
    CURRENT_TIMESTAMP() AS quarantined_at
FROM STREAM customer_updates
WHERE
    operation != 'DELETE'
    AND (
        phone IS null OR NOT (phone RLIKE '^\\+[1-9][0-9]{0,2}-[0-9-]{6,11}$')
    );

CREATE OR REFRESH STREAMING TABLE customers;

CREATE FLOW customers_scd2_flow AS
AUTO CDC INTO customers
FROM STREAM customer_updates_clean
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY process_date
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 2;
