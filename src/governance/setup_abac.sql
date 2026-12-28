USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:schema_name);

SET TAG ON COLUMN customer_amount_by_date_governed.address `pii` = `address`;
SET TAG ON COLUMN customers_current_governed.address `pii` = `address`;
SET TAG ON COLUMN customers_current_governed.phone `pii` = `phone`;
SET TAG ON COLUMN customers_current_governed.customer_tier `sensitivity` = `tier`;

CREATE OR REPLACE FUNCTION mask_pii (pii STRING, first_num INT) RETURNS STRING
RETURN left(pii, first_num) || '***';

CREATE OR REPLACE FUNCTION hide_vip (tier STRING) RETURNS BOOLEAN
RETURN coalesce(tier, '') != 'VIP';

CREATE OR REPLACE POLICY mask_address
ON CATALOG IDENTIFIER(:catalog_name)
COLUMN MASK mask_pii
TO `account users` EXCEPT `data_engineers`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'address') AS address_col
ON COLUMN address_col
USING COLUMNS (4);

CREATE OR REPLACE POLICY mask_phone
ON CATALOG IDENTIFIER(:catalog_name)
COLUMN MASK mask_pii
TO `account users` EXCEPT `data_engineers`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'phone') AS phone_col
ON COLUMN phone_col
USING COLUMNS (4);

CREATE OR REPLACE POLICY hide_vip
ON CATALOG IDENTIFIER(:catalog_name)
ROW FILTER hide_vip
TO `account users` EXCEPT `data_engineers`
FOR TABLES
MATCH COLUMNS has_tag_value('sensitivity', 'tier') AS tier_col
USING COLUMNS (tier_col);
