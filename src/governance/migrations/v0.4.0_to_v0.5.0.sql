-- One-off migration script for upgrading existing v0.4.0 environments before deploying v0.5.0

USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:schema_name);

-- Remove RLS and column mask
ALTER MATERIALIZED VIEW customer_amount_by_date DROP ROW FILTER;
ALTER MATERIALIZED VIEW customers_current ALTER COLUMN email DROP MASK;

-- Remove tags
UNSET TAG ON COLUMN customer_amount_by_date.address `pii`;
UNSET TAG ON COLUMN customers_current.address `pii`;
UNSET TAG ON COLUMN customers_current.phone `pii`;
UNSET TAG ON COLUMN customers_current.customer_tier `sensitivity`;

-- Revoke grants
REVOKE SELECT ON TABLE customers_current FROM `data_analysts`;
REVOKE SELECT ON TABLE customer_amount_by_date FROM `data_analysts`;
