# Databricks Data Engineer Associate Preparation

## 1. Project Overview

This repository contains a hands-on Data Engineering project designed for preparation towards the **Databricks Certified Data Engineer Associate** certification. It implements an automated **Lakeflow Spark Declarative Pipelines (SDP)** *(formerly Delta Live Tables / DLT)* data pipeline for processing customer events and multi-source profile updates using **Lakeflow Connect (Salesforce integration)**, **Declarative Automation Bundles (DAB)**, **Unity Catalog**, **Aiven Kafka**, **Cloudflare R2**, and **GitHub Actions CI/CD**.

## 2. Architecture & Data Flow

Data flows from real-time streaming sources and external object storage through Medallion layers (Bronze, Silver, Gold) processed via Lakeflow Spark Declarative Pipelines (SDP).

- **Bronze Layer**:
  - `events_raw` & `events_clean`: Streaming table ingestion via Kafka stream (`read_kafka`) with SSL/SASL-SCRAM authentication, applying robust data quality expectations (`expect_or_drop` for valid currencies, IDs, amounts, and event timestamps), watermarking, and deduplication.
  - `customer_updates` (Streaming Table via Auto Loader from Cloudflare R2 with `schemaEvolutionMode => 'rescue'`, `unescapedQuoteHandling => 'RAISE_ERROR'`, and strict NOT NULL / format expectations) with temporary validation/quarantine views (`customer_updates_clean`, `customer_updates_quarantine`).
  - `sf_contact` & `contacts_clean` (Temporary View): Contact data ingested from Salesforce via Lakeflow Connect, synchronizing customer profiles and tiers.
  - `currency_rates`: Delta table storing daily exchange rates for `USD` and `EUR` relative to `BYN`, populated periodically via an orchestrated Python task.
- **Silver Layer**:
  - `events_enriched`: Streaming table joining `events_clean` with `currency_rates` (via interval windowing) to normalize transaction amounts into `amount_byn`.
  - `customers`: Streaming table populated via **Auto CDC / SCD Type 2** (`AUTO CDC INTO`) from combined R2 and Salesforce sources keyed on `customer_id`, handling soft deletes (`APPLY AS DELETE WHEN operation = 'DELETE'`) and sequence ordering.
- **Gold Layer**:
  - `amount_by_date`: Materialized view aggregating total transaction amounts by event date (`date_total_byn`).
  - `customer_amount_by_date / customer_amount_by_date_governed`: Materialized view joining events_enriched and customers (point-in-time SCD Type 2 lookup) to calculate daily totals per customer.
  - `customers_current / customers_current_governed`: Materialized view maintaining the latest active view of customer profiles (__end_at IS null).
  - `customer_recent_transactions`: Materialized view tracking recent transactions per customer.
- **Lakebase Synced Tables (PostgreSQL)**:
  - Synchronized tables (`customer_recent_transactions_synced`, `customer_amount_by_date_synced`, `customers_current_synced`) syncing Gold layer materialized views into an autoscaling PostgreSQL database (`postgres-main` / `customer_events_db`) for low-latency operational queries.

### Governance & Data Security Model

The project demonstrates all four Unity Catalog data protection mechanisms without overlapping conflicts:

- **Classic Row-Level Security (`ROW FILTER`)**: `filter_customer_sales` on `customer_amount_by_date` restricts `data_analysts` to `country_code = 'BY'`.
- **Classic Column Masking (`COLUMN MASK`)**: `mask_email` on `customers_current.email` partially obfuscates email addresses for non-engineers.
- **ABAC Column Masking (`CREATE POLICY ... COLUMN MASK`)**: Governed tag `pii` (`address`, `phone`) masks tagged columns across the catalog via `mask_pii` (`EXCEPT data_engineers`).
- **ABAC Row-Level Security (`CREATE POLICY ... ROW FILTER`)**: Governed tag `sensitivity = 'tier'` on `customers_current.customer_tier` filters out `VIP` records for non-engineers via `filter_non_vip`.
- **Separation of Governed MVs**: Base MVs are kept clean for Lakebase synchronization, while separate `*_governed` MVs apply row filters, column masking, and ABAC policies for `data_analysts` / BI users.

### Data Flow Diagram (Mermaid)

```mermaid
graph TD
    subgraph EXT["External Sources"]
        R2["Cloudflare R2 (Customer CSVs)"]
        SF["Salesforce (Contacts)"]
        PG["Python Event Generator"]
        CW_K["Cloudflare Worker Kafka Generator"]
        K[("Aiven Kafka")]
        API["CurrencyBeacon API"]
    end

    subgraph UC["Databricks Unity Catalog"]
        CAT[("Catalog: prep_dev / prep_prod")]
        SCH[("Schema: default")]
        SC["Secret Scope: project_secrets"]
    end

    subgraph BR["Databricks: Bronze Layer"]
        ER["Streaming Table: events_raw"]
        EC["Streaming Table: events_clean"]
        CU["Streaming Table: customer_updates"]
        CUQ["Streaming Table: customer_updates_quarantine"]
        CRD["Delta Table: currency_rates"]
    end

    subgraph SL["Databricks: Silver Layer"]
        EE["Streaming Table: events_enriched"]
        C["Streaming Table: customers (SCD Type 2)"]
    end

    subgraph GL["Databricks: Gold Layer"]
        CRT["MV: customer_recent_transactions"]
        ABD["MV: amount_by_date"]
        CAD["MV: customer_amount_by_date"]
        CC["MV: customers_current"]
        subgraph GLB["Governed Gold (BI / data_analysts)"]
            CADG["MV: customer_amount_by_date_governed"]
            CCG["MV: customers_current_governed"]
        end
    end

    subgraph LB["Lakebase Autoscaling (PostgreSQL)"]
        subgraph SYNC["Unity Catalog Synced Tables"]
            SYNC1["customer_recent_transactions_synced"]
            SYNC2["customer_amount_by_date_synced"]
            SYNC3["customers_current_synced"]
        end
        PGDB[("Postgres DB: customer_events_db")]
    end

    subgraph AL["Alerts & Notifications"]
        PHONE["Alert: Customer Phone Quarantine"]
        RESCUED["Alert: Rescued Data"]
        JCS["Notification: cusomer_events_job Status"]
        CW["Cloudflare Worker (Telegram Webhook)"]
    end

    subgraph JOBS["Lakeflow Jobs & Pipelines"]
        JC["Job: customer_events_job"]
        JF["Job: fetch_currency_rates_job"]
        SD["Pipeline: salesforce_ingestion"]
        JA["Job: setup_abac"]
    end

    %% External to Bronze
    PG --> K
    CW_K --> K
    K --> ER
    R2 --> CU
    SF --> SD --> CU
    API --> JF --> CRD

    %% Bronze to Silver
    ER --> EC
    CU --> CUQ
    CU --> C
    EC --> EE
    CRD --> EE

    %% Silver to Gold
    EE --> ABD
    EE --> CAD
    EE --> CRT
    C --> CAD
    C --> CC

    %% Gold to Governed MVs (RLS, Column Masking, ABAC)
    CAD --> CADG
    CC --> CCG

    %% Gold to Lakebase
    CRT --> SYNC1 --> PGDB
    CAD --> SYNC2 --> PGDB
    CC --> SYNC3 --> PGDB

    %% Alerts
    CUQ --> PHONE
    EE -. "_rescued_data" .-> RESCUED
    PHONE --> CW
    RESCUED --> CW
    JCS --> CW

    %% UC Governance
    CAT -.-> SCH
    SCH -.-> BR
    SCH -.-> SL
    SCH -.-> GL
    SCH -.-> SYNC
    SC -.-> JC
    JA -. "ABAC tags" .-> GLB

    %% Jobs Orchestration
    JC --> JF
    JC --> SD
    JC --> EE
    JC --> CU
    JC --> SYNC
    JC --> PHONE
    JC --> RESCUED
    JC --> JCS
```

### Pipeline Graph (Databricks Lakeflow UI)

![Lakeflow Pipeline DAG](docs/images/pipeline_dag.png)

## 3. Repository Structure

```text
.
├── .github/
│   └── workflows/
│       └── deploy.yml                   # GitHub Actions CI/CD deployment & integration test pipeline
├── cloudflare/
│   ├── aiven-kafka-generator/           # Cloudflare Worker for continuous event generation to Aiven Kafka (see [docs](cloudflare/aiven-kafka-generator/README.md))
│   └── telegram-webhook/                # Cloudflare Worker for Telegram job notification webhooks (see [docs](cloudflare/telegram-webhook/README.md))
├── databricks.yml                       # Main Declarative Automation Bundle configuration
├── docs/
│   ├── images/
│   │   └── pipeline_dag.png             # Lakeflow pipeline DAG diagram
│   └── notes.md                         # Technical notes: Kafka/SDP patterns, governance, streaming ops
├── kafka_certs/
│   └── ca.pem                           # Aiven Kafka CA certificate stored in managed volume
├── README.md                            # Project documentation and guide
├── resources/
│   ├── variables.yml                    # Bundle variables definition
│   ├── infrastructure.yml               # Unity Catalog schemas, managed volumes, secret scopes & external locations
│   ├── salesforce_connection.json       # Salesforce connection definition for Lakeflow Connect
│   ├── lakebase.yml                     # Lakebase autoscaling PostgreSQL project & synced tables configuration
│   ├── pipelines/
│   │   ├── customer_events.pipeline.yml # Lakeflow SDP pipeline definition (Events, R2 customers & aggregation)
│   │   └── salesforce_ingestion.pipeline.yml # Lakeflow Connect pipeline for Salesforce Contacts ingestion
│   ├── jobs/
│   │   ├── customer_events.job.yml      # Lakeflow Job orchestrating the main pipeline (every 30 mins)
│   │   ├── fetch_currency_rates.job.yml # Lakeflow Job fetching currency rates daily at 08:00 UTC
│   │   └── setup_abac.job.yml           # Lakeflow Job applying ABAC governance policies
│   └── alerts/
│       ├── phone_quarantine.alert.yml   # Alert for bad/quarantined customer phones
│       └── rescued_data.alert.yml       # Alert for rescued records in Auto Loader ingestion
├── salesforce/
│   └── databricks-org/                  # Salesforce project metadata & setup 
├── scripts/
│   ├── generate_events.py               # Kafka event generator script for development & testing
│   └── requirements.txt                 # Python dependencies for scripts
├── src/
│   ├── governance/
│   │   ├── setup_uc_grants.sql          # SQL script for granting Unity Catalog privileges & CREATE CONNECTION
│   │   ├── setup_uc_functions.sql       # SQL script for row filters & column masking functions
│   │   ├── setup_abac.sql               # SQL script applying governed tags, row filters & column masks policies
│   │   └── migrations/                  # Migration SQL scripts (e.g. v0.4.0 to v0.5.0)
│   ├── lakebase/
│   │   └── setup_postgres.sql           # PostgreSQL script for Lakebase roles, grants and indexes
│   ├── pipelines/
│   │   ├── 01a_customers_r2.sql         # Silver customer updates & quarantine flow from R2 Auto Loader
│   │   ├── 01b_customers_sf.sql         # Silver Salesforce contacts integration flow
│   │   ├── 01c_customers_scd2.sql       # Silver customer SCD Type 2 CDC flow combining R2 and Salesforce
│   │   ├── 02_events.py                 # Bronze raw_events (Kafka stream) & enriched_events
│   │   └── 03_aggregations.sql          # Gold materialized views & aggregations
│   └── tasks/
│       └── fetch_currency_rates.py      # Python script fetching daily rates from CurrencyBeacon API & merging into Delta
└── test_data/
    ├── customers/                       # Test CSV files for customer profiles
    └── events/                          # Test CSV files for customer events
```

- [Salesforce Project Setup](salesforce/databricks-org/README.md) - Salesforce Project to integration
- [Telegram Webhook Setup](cloudflare/telegram-webhook/README.md) — Cloudflare Worker configuration for job & alert notifications.
- [Aiven Kafka Generator](cloudflare/aiven-kafka-generator/README.md) - Cloudflare Worker for kafka generator
- [Local Kafka Generator](scripts/README.md) - Local python kafka generator
- [Engineering Notes & Lessons Learned](docs/notes.md) — Notes on Lakeflow SDP, Auto Loader, RocksDB, and Unity Catalog Governance.

## 4. Tech Stack

- **Declarative Automation Bundles (DAB)**: Infrastructure as Code for defining, validating, and deploying Databricks resources across environments.
- **Lakeflow Spark Declarative Pipelines (SDP / DLT)**: Declarative SQL and Python streaming tables, Auto CDC (SCD Type 2), data quality expectations, and materialized views running serverless with Photon acceleration.
- **Lakeflow Jobs**: Workflow orchestration, scheduling (Quartz cron), and notification webhooks.
- **Unity Catalog**: Unified governance managing catalogs (`prep_dev`, `prep_prod`), schemas, managed volumes (`files`), secret scopes, and external storage locations.
- **Aiven Kafka**: Real-time event streaming source secured with SASL-SCRAM and SSL.
- **Salesforce (`salesforce/databricks-org`)**: Salesforce metadata for Contact integration, OAuth M2M Client Credentials app, and sample data seeding.
- **Cloudflare Workers (`cloudflare/`)**: Serverless components for Telegram notifications (`telegram-webhook`) and continuous Kafka event generation (`aiven-kafka-generator`).
- **GitHub Actions**: Automated CI/CD pipelines for bundle validation, deployment, R2 test data syncing, secret provisioning, and pipeline integration tests.

### Prerequisites & Cost ($0 Free-Tier Stack)

All infrastructure components in this project run entirely on **free tiers**, making it reproducible at **$0 cost**:

- **Databricks Free Edition**: Serverless compute, Lakeflow Declarative Pipelines, Lakeflow Connect, Lakeflow Jobs, and Unity Catalog.
- **Salesforce Developer Edition**: Free permanent dev environment for CRM metadata, custom fields, and OAuth 2.0 Client Credentials flow.
- **Aiven Free Plan**: Managed Apache Kafka & Karapace REST Proxy cluster.
- **Cloudflare Free Plan**: Cloudflare Workers (cron event generator & Telegram webhook) and **Cloudflare R2** object storage *(requires a payment method on file for verification, but includes **10 GB/month of free storage** and free Class A/B operations within limits—more than enough for this project)*.
- **CurrencyBeacon Free Tier** & **GitHub Actions** (standard free runner minutes).

## 5. Unity Catalog & Access Setup

Before deploying the bundle via GitHub Actions or running pipelines manually, configure the required groups and Unity Catalog permissions using the UI (Account Console / Workspace Settings) rather than legacy workspace-local groups:

1. **Create the `data_engineers` group:**
   - Go to **Databricks Account Console** (or **Workspace Settings → Identity and access → Groups**).
   - Create a group named `data_engineers`.
   - Add your developer accounts **and the GitHub Actions Service Principal** to this group.
   - *(Optional)* Grant the group workspace access and permissions to manage the Declarative Automation Bundle / Secret Scopes.

2. **Create the `data_analysts` group:**
   - Create a group named `data_analysts` for read-only access to Gold layer tables.
   - Add analyst accounts to this group.

3. **Create the Cloudflare R2 Storage Credential:**
   - Go to **Catalog Explorer → Manage → Credentials → Create credential**.
   - Create a Storage Credential named `r2_bucket_cred` using your Cloudflare R2 Account ID, Access Key ID and Secret Access Key.

4. **Grant Unity Catalog privileges & create Governed Tags:**
   - Open the **Databricks SQL Editor** as an Account/Workspace Admin.
   - Run [`src/governance/setup_uc_grants.sql`](src/governance/setup_uc_grants.sql) to:
     - Grant catalog (`USE CATALOG`, `CREATE SCHEMA`, `MANAGE`), volume, and external location privileges to `data_engineers`.
     - Create account-level **Governed Tags** (`pii`, `sensitivity`) and grant `ASSIGN` to `data_engineers`.
     - Grant `USE CATALOG`, `USE SCHEMA`, and Gold-layer `SELECT` privileges to `data_analysts`.
   - *(Note: `setup_uc_functions.sql` runs automatically as the first task of `customer_events_job`, and `setup_abac.sql` is executed via the `setup_abac` Lakeflow Job after the pipeline tables are created.)*

## 6. Configuration & Deployment (DAB)

### Environments & Variables (`databricks.yml`)

The bundle defines two targets:

- **`dev`**:
  - Mode: `development` (automatically prefixes schemas/resources for isolated development).
  - Catalog: `prep_dev`, Base Schema: `default`.
  - Kafka Topic: `dev_raw_events`.
- **`prod`**:
  - Mode: `production`.
  - Catalog: `prep_prod`, Schema: `default`.
  - Kafka Topic: `prod_raw_events`.
  - Runs as a Service Principal with explicit ACL permissions (`CAN_MANAGE`).

### Essential DAB Commands

- **Validate bundle configuration**:

  ```bash
  databricks bundle validate
  ```

- **Run the orchestration jobs**:

  ```bash
  databricks bundle run customer_events_job -t dev
  databricks bundle run fetch_currency_rates_job -t dev
  databricks bundle run setup_abac -t dev
  ```

- **Migrating from v0.4.0 to v0.5.0**:
  - For upgrading an existing environment from `v0.4.0` to `v0.5.0` (adding Lakebase autoscaling, synced tables, and governed MVs separation), see [docs/migrations/v0.4.0_to_v0.5.0.md](docs/migrations/v0.4.0_to_v0.5.0.md).

## 7. Kafka Event Generator (`scripts/`)

The repository includes a utility script in the `scripts/` folder (`generate_events.py`) to simulate and stream transactional events directly into Aiven Kafka. This is useful for testing real-time ingestion in the Bronze `raw_events` table.

### Features

- Connects securely to Aiven Kafka using SASL-SCRAM authentication and SSL (`kafka_certs/ca.pem`).
- Connects to Salesforce to get Contact Ids for generation
- Randomly generates JSON events containing:
  - `event_id` (UUID)
  - `customer_id` (combined from numeric range and active Salesforce Contact IDs)
  - `amount` (random float between 10.0 and 500.0)
  - `currency` (`USD`, `BYN`, or `EUR` weighted)
  - `date` (current date)
- Sends messages asynchronously with delivery reports and random throttling (10–20 seconds interval).

### Example Usage

See [README.md](scripts/README.md) for further instructions

## 8. Salesforce Integration Setup (`salesforce/databricks-org/`)

The repository includes a Salesforce project (`salesforce/databricks-org/`) containing custom fields (`Customer_Tier__c`), a restrictive permission set (`Contacts_Access`), and an External Client App (`Contacts_Service`) configured for OAuth 2.0 Client Credentials flow.

See [README.md](salesforce/databricks-org/README.md) for the deployment instructions

## 9. Cloudflare Workers Setup (`cloudflare/`)

- **Aiven Kafka Generator (`cloudflare/aiven-kafka-generator/`)**: Continuous event generation worker. See [`cloudflare/aiven-kafka-generator/README.md`](cloudflare/aiven-kafka-generator/README.md).
- **Telegram Webhook (`cloudflare/telegram-webhook/`)**: Bridges Databricks SQL webhook notifications to Telegram. See [`cloudflare/telegram-webhook/README.md`](cloudflare/telegram-webhook/README.md).

## 10. CI/CD Pipeline

The GitHub Actions workflow (`.github/workflows/deploy.yml`) automates deployment and integration testing:

1. **Triggers**: Runs on push to `develop` or `master`, pull requests to `master`, or manual `workflow_dispatch`.
2. **`deploy-dev` Job** (on `develop` branch or PR):
   - Validates bundle configuration (`databricks bundle validate`).
   - Deploys bundle to `dev` target (`databricks bundle deploy -t dev --auto-approve`).
   - Automatically creates or updates the Unity Catalog Connection for Salesforce via `jq` + `databricks connections` using `SF_CLIENT_SECRET`.
   - Syncs test customer CSVs to Cloudflare R2 external storage bucket.
   - Uploads Kafka CA certificates (`ca.pem`) to the Databricks managed volume.
   - Provisions required secrets (`kafka_user`, `kafka_password`, `currencybeacon_api_key`) into the Databricks secret scope.
   - Triggers integration test execution in sequence:
     1. `fetch_currency_rates_job` — populates currency rates
     2. `customer_events_job` — runs main pipeline (includes `setup_uc_functions` task)
     3. `setup_abac` — applies ABAC governance policies (governed tags, row filters, column masks)
3. **`deploy-prod` Job** (on `master` branch push):
   - Validates bundle configuration and deploys to `prod` target under GitHub `production` environment protection rules (including automated UC Salesforce connection provisioning).
