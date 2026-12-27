-- grant privileges
GRANT USAGE ON SCHEMA :"schema_name" TO customer_events_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA :"schema_name" TO customer_events_ro;

-- create indicies
CREATE INDEX IF NOT EXISTS customer_recent_transactions_customer_id_idx ON :"schema_name".customer_recent_transactions_synced(customer_id);
CREATE INDEX IF NOT EXISTS customer_amount_by_date_country_idx ON :"schema_name".customer_amount_by_date_synced(country_code);
CREATE INDEX IF NOT EXISTS customer_current_email_idx ON :"schema_name".customers_current_synced(lower(trim(email)));
