USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:schema_name);

--RLS
CREATE OR REPLACE FUNCTION filter_customer_sales(country_code STRING)
RETURN (
    is_account_group_member('data_engineers')
    OR coalesce(country_code, '') = 'BY'
);

-- Column masking
CREATE OR REPLACE FUNCTION mask_email(email STRING)
RETURN CASE
    WHEN
        is_account_group_member('data_engineers')
        THEN email
    ELSE concat(left(email, 2), '***@', split(email, '@')[1])
END;
