-- ============================================================================
-- Unity Catalog Permissions Setup (v0.2.1)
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
