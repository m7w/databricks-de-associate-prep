CREATE OR REFRESH MATERIALIZED VIEW customer_recent_transactions
AS SELECT
    event_id,
    customer_id,
    coalesce(amount, amount_byn) AS amount,
    coalesce(currency, 'BYN') AS currency,
    amount_byn,
    event_ts
FROM events_enriched
WHERE event_date > current_date() - INTERVAL 7 DAYS;

CREATE OR REFRESH MATERIALIZED VIEW amount_by_date
AS SELECT event_date, round(sum(amount_byn), 2) AS date_total_byn
FROM events_enriched
GROUP BY event_date;

CREATE OR REFRESH MATERIALIZED VIEW customer_amount_by_date
AS
SELECT
    e.customer_id,
    coalesce(
        c.full_name,
        'Unknown/Deleted'
    ) AS full_name,
    c.country_code,
    c.address,
    c.customer_tier,
    e.event_date AS date,
    round(sum(amount_byn), 2) AS date_total_byn
FROM events_enriched e
LEFT JOIN customers c
    ON
        e.customer_id = c.customer_id
        AND event_ts >= __start_at
        AND (event_ts < __end_at OR __end_at IS null)
GROUP BY
    e.customer_id,
    full_name,
    c.country_code,
    c.address,
    c.customer_tier,
    e.event_date;

CREATE OR REFRESH MATERIALIZED VIEW customers_current
AS
SELECT
    customer_id,
    full_name,
    first_name,
    last_name,
    email,
    phone,
    country_code,
    address,
    customer_tier,
    source,
    __start_at AS updated_at
FROM customers
WHERE __end_at IS null;

CREATE OR REFRESH MATERIALIZED VIEW customer_amount_by_date_governed
WITH ROW FILTER ${catalog_name}.${schema_name}.filter_customer_sales ON (country_code)
AS SELECT *
FROM customer_amount_by_date;

CREATE OR REFRESH MATERIALIZED VIEW customers_current_governed (
    customer_id string,
    full_name string,
    first_name string,
    last_name string,
    email string MASK ${catalog_name}.${schema_name}.mask_email,
    phone string,
    country_code string,
    address string,
    customer_tier string,
    source string,
    updated_at timestamp
)
AS SELECT *
FROM customers_current;
