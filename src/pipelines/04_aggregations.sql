CREATE OR REFRESH MATERIALIZED VIEW amount_by_date
AS SELECT event_date, round(sum(amount_byn), 2) AS date_total_byn
FROM enriched_events
GROUP BY event_date;

CREATE OR REFRESH MATERIALIZED VIEW customer_amount_by_date
AS
SELECT
    e.customer_id,
    coalesce(
        nullif(concat(c.first_name, ' ', c.last_name), ''),
        c.name,
        'Unknown/Deleted'
    ) AS full_name,
    c.country_code,
    c.address,
    c.customer_tier,
    e.event_date AS date,
    round(sum(amount_byn), 2) AS date_total_byn
FROM enriched_events e
LEFT JOIN customers c
    ON
        e.customer_id = c.customer_id
        AND event_date >= __start_at
        AND (event_date < __end_at OR __end_at IS null)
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
    coalesce(
        nullif(concat(first_name, ' ', last_name), ''),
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
    __start_at AS updated_at
FROM customers
WHERE __end_at IS null;
