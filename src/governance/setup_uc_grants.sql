-- ============================================================================
-- Unity Catalog Permissions Setup (v0.5.0)
-- Run as Account Admin / Workspace Admin / Catalog Owner
-- Prerequisite: Add both developer users and the CI/CD Service Principal
-- to the `data_engineers` account group.
-- ============================================================================

-- 1. Dev environment (when schema & volume are pre-created manually)
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG prep_dev TO `data_engineers`;

-- 2. Prod environment (DAB creates schemas automatically and inherits ownership)
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG prep_prod TO `data_engineers`;

-- 3. External Location permissions for Cloudflare R2 integration
GRANT CREATE EXTERNAL LOCATION ON METASTORE TO `data_engineers`;
GRANT CREATE EXTERNAL LOCATION ON STORAGE CREDENTIAL `r2_bucket_cred` TO `data_engineers`;

-- 4. Account-level Governed Tags
CREATE GOVERNED TAG pii VALUES ('address', 'phone');
GRANT ASSIGN ON GOVERNED TAG pii TO `data_engineers`;
CREATE GOVERNED TAG sensitivity VALUES ('tier');
GRANT ASSIGN ON GOVERNED TAG sensitivity TO `data_engineers`;

-- 5. Create policies permission
GRANT MANAGE ON CATALOG prep_dev TO `data_engineers`;
GRANT MANAGE ON CATALOG prep_prod TO `data_engineers`;

-- 6. Rights for Gold to data_analytics
USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:schema_name);

GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog_name) TO `data_analysts`;
GRANT SELECT ON TABLE amount_by_date TO `data_analysts`;
GRANT SELECT ON TABLE customers_current_governed TO `data_analysts`;
GRANT SELECT ON TABLE customer_amount_by_date_governed TO `data_analysts`;

-- 7. Create connections
GRANT CREATE CONNECTION ON METASTORE TO `data_engineers`;
