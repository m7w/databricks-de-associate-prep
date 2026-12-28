# Databricks notes

## Lakeflow Pipelines — Ingestion, Constraints & State Management

### 1. `read_files()` Type Inference & `schemaHints` in Bronze

* **`read_files()` Infers Types by Default:** Unlike `spark.read.format("csv")` (where `inferSchema` defaults to `false`), the SQL TVF `read_files()` defaults to `inferColumnTypes => true` for CSV/JSON. Numeric strings (e.g., `customer_id = "101"`) may infer `IntegerType` and fail merging into existing `StringType` Bronze column (`DELTA_MERGE_INCOMPATIBLE_DATATYPE`).

* **Best Practice (Permissive CSV Bronze):** Explicitly disable inference (`inferColumnTypes => false`) and use `schemaHints` for columns that might be missing in older files:

  ```sql
  FROM STREAM read_files(
      '\${source_path}',
      format => 'csv',
      header => true,
      inferColumnTypes => false,
      schemaEvolutionMode => 'addNewColumns',
      schemaHints => 'first_name STRING, last_name STRING, email STRING'
  )
  ```

* **Why `schemaHints` Matters:** Downstream views/tables fail with `UNRESOLVED_COLUMN` if they reference new columns before Auto Loader physically reads a file containing them. `schemaHints` registers columns immediately (populating `NULL` for older files).

---

### 2. Lakeflow SDP `CONSTRAINT ... EXPECT` Evaluates Output Columns

* **Gotcha:** `CONSTRAINT ... EXPECT (...)` rules evaluate the **output schema** of the `SELECT`, not upstream input columns.
* **Best Practice:** Keep boolean validation flags (e.g., `is_valid_phone`, `is_valid_process_date`) in the Silver `clean` table's `SELECT` output so `EXPECT` can validate/drop, then strip flags at final sink (e.g., `COLUMNS * EXCEPT (...)` in `AUTO CDC`).

---

### 3. Decouple Stateless Bronze from Stateful Silver (Kafka Pattern)

* **Risk of Stateful Bronze:** Putting `from_json()`, `@dp.expect_or_drop()`, or stateful operators (`dropDuplicatesWithinWatermark`) in Kafka Bronze couples ingestion to parsing/deduplication. Changing stateful topology/keys invalidates streaming state directory (`Cannot restart streaming query... state directory is empty or missing`), forcing full refresh—which fails if messages expired past Kafka retention.
* **Production Pattern:**
  1. **`kafka_raw` (Bronze — Stateless Append-Only):** Ingest raw `key`, `value` (as `STRING`), `topic`, `partition`, `offset`, `timestamp`, `ingested_at` with zero filters/stateful ops.
  2. **`@dp.temporary_view` (Intermediate Parsing):** Parse JSON (`from_json`), cast timestamps (`try_to_timestamp`), compute validation flags in memory.
  3. **`clean_events` (Silver — Stateful & Validated):** Apply `@dp.expect_or_drop` and `.withWatermark(...).dropDuplicatesWithinWatermark(["event_id"])` here. Future parsing/watermark changes only require refreshing Silver from `kafka_raw`.

---

### 4. Renaming Tables in Lakeflow Spark Declarative Pipelines (SDP)

* **Why `ALTER TABLE ... RENAME TO` Doesn't Work:** Every streaming table/MV is bound to an internal flow ID, backing materialization (`__materialization_mat_...`), and checkpoint directory.
* **What Happens When Renaming in Code:** Changing `@dp.table(name="old_name")` to `@dp.table(name="new_name")` treats `new_name` as a **brand-new dataset** (new checkpoint, from scratch) while dropping/orphaning `old_name`. Manual `ALTER TABLE RENAME` beforehand causes conflicts or gets bypassed.
* **Best Practices:**
  * **Temporary Views (`@dp.temporary_view` / `CREATE TEMPORARY VIEW`):** Not materialized—rename freely anytime.
  * **Dev / Re-ingestable Sources (Kafka `earliest`, R2/S3):** Rename in code, deploy, let pipeline materialize new tables from source, clean up orphans (`DROP TABLE IF EXISTS old_name`).
  * **Prod Bronze Beyond Source Retention:** If raw messages expired (e.g., past Kafka retention):
    1. Keep old table as read-only (`old_name_legacy`) and `UNION ALL` with new Bronze stream in Silver, or
    2. Pre-create/backfill new table (`INSERT INTO new_name SELECT * FROM old_name`) and start new Kafka stream from exact last processed offset (`startingOffsets`).

---

### 5. `from_json()` Struct Nullability Trap in `PERMISSIVE` Mode

* **Gotcha:** Default `F.from_json(col, schema)` runs in `PERMISSIVE` mode. Even malformed/truncated JSON (e.g., `"{'user_id':"`) constructs a non-null struct `Row(field1=None, field2=None)` instead of `NULL`. `F.col("parsed_data").isNotNull()` evaluates `true` on corrupt JSON.
* **Best Practice:** Never rely on struct-level `isNotNull()`. Validate required parsed fields explicitly (`event_id IS NOT NULL`, `amount IS NOT NULL`) via `@dp.expect_or_drop`, or pass `{"mode": "FAILFAST"}` / configure `columnNameOfCorruptRecord`.

---

### 6. Multi-Source Ingestion & Zero-Refresh Backfills with `APPEND FLOW`

* **Why `unionByName` Forces Full Refreshes:** Combining sources via `.unionByName()` binds exact source count into one shared checkpoint (`There are [1] sources in the checkpoint offsets and now there are [2] sources`). Adding/removing a backfill source invalidates checkpoint, requiring `--full-refresh`.

* **Production Pattern (`@dp.append_flow` / `CREATE FLOW ... INSERT INTO`):**
  * Each flow into a target streaming table maintains its **own isolated checkpoint**.
  * Attach a temporary backfill flow to recover historical records expired past Kafka retention, run once, delete the flow from code—**zero impact or full refresh on main streaming flow**.

* **Example (Recovering Expired Kafka Events):**

  ```python
  @dp.append_flow(target="events_clean", name="legacy_events_backfill_flow")
  def legacy_events_backfill_flow():
      return (
          spark.readStream.table("legacy_raw_events")
          .filter("event_date < '2026-12-07'")
          .select(
              "event_id", "customer_id", "amount", "currency",
              "event_ts", "event_date", "topic",
              F.col("timestamp").alias("broker_ts"),
          )
      )
  ```

---

### 7. Stream-Static Joins vs. Materialized Views for Late-Updating Dimensions

* **Behavior:** Streaming table (`events_enriched`) joining streaming source (`events_clean`) with static dimension (`currency_rates`) evaluates join **only for new micro-batch rows** against current static snapshot.
* **Implication:** Already-processed events are **never recomputed** if reference table updates retroactively (e.g., intraday FX rate corrections).
* **Design Choice:**
  * **`STREAMING TABLE`** when business rules require locking dimension value (FX rate) at ingestion time.
  * **`MATERIALIZED VIEW`** when downstream aggregations must auto-recompute on reference table changes.

---

### 8. Auto Loader Schema Evolution & Partial Full Refresh Pitfalls (SDP / Lakeflow)

* **Schema Checkpoint Persistence (`_schemas`):**
  * With `schemaEvolutionMode => 'addNewColumns'` + `header => true`, a malformed file missing its header causes Auto Loader to treat first data row as column names and persist them in `_schemas` checkpoint.
  * Even if broken file is deleted/replaced, subsequent runs fail on `DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES` until **Full Refresh** clears corrupted checkpoint.
* **Production Rule:**
  * Use `schemaEvolutionMode => 'rescue'` (or explicit `schema => '...'`) for untrusted/manual file drops (CSVs in R2/S3)—malformed headers/rows land in `_rescued_data` without corrupting metadata or halting pipeline.
  * Use `schemaEvolutionMode => 'addNewColumns'` only for trusted, contract-governed upstream sources.

---

### 9. CSV Parsing Edge Cases, File Re-ingestion & AUTO CDC Idempotency

* **Missing Delimiters in All-`STRING` Bronze Don't Trigger `_rescued_data`:**
  * With `inferColumnTypes => false`, all Bronze columns are `STRING`.
  * If a CSV row has fewer commas than header (e.g., 7 fields instead of 10), parser shifts values left into available `STRING` columns, fills trailing with `NULL`—no failure, no `_rescued_data`.
  * Catch via **Silver data quality rules / quarantine** (malformed email, `updated_at IS NULL`).
  * To trigger `_rescued_data` in all-`STRING` CSV: break CSV syntax (unclosed quote on last line) **or** exceed column count (with `schemaEvolutionMode => 'rescue'`).

* **Re-uploading Files Under New Name (`customers_tt.csv` → `customers_ttt.csv`):**
  * Auto Loader tracks files by path/name in RocksDB state; deleting processed file from R2 has no effect.
  * New file with previously seen records re-ingests into Bronze (`customer_updates`) and append-only Silver (`customer_updates_clean`) as duplicates with new `source_file`/`ingested_at`.
  * **Idempotency via `AUTO CDC`:** Downstream `AUTO CDC` (`KEYS` + `SEQUENCE BY`) deduplicates/merges by business key and sequence timestamp, preventing duplicate active records in SCD Type 2 target (`customers`) and Gold (`customers_current`).

* **Unclosed Quote Without `RAISE_ERROR` Concatenates Tail Into Last Column:**
  * In default Spark CSV parsing (without `unescapedQuoteHandling => 'RAISE_ERROR'`), an unclosed quote on the last line does **not** route to `_rescued_data`—it swallows the remainder of the file into the last column as a single string.
  * With `RAISE_ERROR` (strict RFC 4180), unescaped/unclosed quotes fail validation and route to `_rescued_data` (under `PERMISSIVE` mode). See Point 10 below for strict config.

---

### 10. Quarantine Remediation Pattern & Strict RFC 4180 CSV Parsing

* **Quarantine Remediation (`AUTO CDC` + `APPEND FLOW`):**
  * **Never `DELETE` from active `STREAMING TABLE` quarantine or clean layer:** Violates append-only guarantees, triggers `DELTA_SOURCE_IGNORE_DELETE` downstream.
  * Keep quarantine immutable as audit log (alert on new rows: `WHERE ingested_at >= current_timestamp() - INTERVAL 1 DAY`).
  * **Remediation Workflow:**
    1. Fix record in upstream source / drop patch CSV into R2, **or**
    2. Write corrected records to manual-fix staging table, attach second `APPEND FLOW` into target `AUTO CDC` table (`KEYS` + `SEQUENCE BY` ensures idempotent SCD Type 2 updates without duplicates).

* **Enforcing Strict RFC 4180 Compliance in Spark CSV (`read_files`):**
  * Default Univocity parser: `unescapedQuoteHandling => 'STOP_AT_CLOSING_QUOTE'` silently swallows malformed quotes (e.g., `"Broken" quote`).
  * **Strict Bronze Config:**
    * Set `unescapedQuoteHandling => 'RAISE_ERROR'` so unescaped/unclosed quotes fail RFC 4180 and route to `_rescued_data` (under `PERMISSIVE` mode).
    * Pair with `schemaEvolutionMode => 'rescue'` so extra columns also land in `_rescued_data`.
  * **Silver Responsibility:** Under RFC 4180, rows with *fewer* delimiters than header are legally parsed with trailing `NULL`s; enforce `NOT NULL` on required fields (`customer_id`, `email`, `process_date`) in Silver validation/quarantine rules.

---

### 11. Monitoring `_rescued_data` in Bronze & Alert Windowing

* **Bronze `_rescued_data` Alert:** Even with all-`STRING` CSV, `read_files` populates `_rescued_data` for unescaped delimiters (extra columns) or header casing mismatches. Add dedicated SQL Alert on Bronze (`WHERE _rescued_data IS NOT NULL`) to catch malformed source files early.
* **SQL Alert Time Windowing in DAB:** `alert_task` only accepts `alert_id` (cannot pass job runtime params like `{{job.start_time.iso_datetime}}`). Align alert query lookback with job's cron interval (e.g., `WHERE quarantined_at >= current_timestamp() - INTERVAL 30 MINUTES` for 30-min schedule) and set `retrigger_seconds` conservatively to prevent alert fatigue.

---

## Lakeflow Spark Declarative Pipelines (SDP) — Best Practices & Gotchas

### 1. Avoid `SELECT *` Across Pipeline Layers (Especially Before `AUTO CDC`)

* **Problem:** `SELECT *` in Silver or `COLUMNS * EXCEPT (...)` in `AUTO CDC` tightly couples downstream to raw source schema changes. New columns or type shifts in Bronze immediately propagate, causing mismatches or unintended mutations.
* **Best Practice:**
  * **Bronze:** Permissive—ingest CSV/JSON as `STRING` (`inferSchema => false`, `schemaEvolutionMode => 'addNewColumns'`).
  * **Silver & `AUTO CDC`:** Explicit—list columns, exclude technical fields (`_rescued_data`), apply `try_cast()` at Bronze → Silver boundary. New Bronze columns don't break downstream until intentionally promoted.

---

### 2. `schemaEvolutionMode => 'addNewColumnsWithTypeWidening'` vs. `TBLPROPERTIES ('delta.enableTypeWidening' = 'true')`

Two different stages (Read vs. Write), complementary:

* **`schemaEvolutionMode => 'addNewColumnsWithTypeWidening'` (Reader/Auto Loader):** Widens inferred types in schema metadata when new files arrive (`INT` → `BIGINT`, `DATE` → `TIMESTAMP`) instead of routing to `_rescued_data` or failing. Only safe widening, not arbitrary casts.
* **`TBLPROPERTIES ('delta.enableTypeWidening' = 'true')` (Target Delta Table):** Allows the Delta table to change column type in the transaction log without rewriting Parquet.
* **Takeaway:** For raw CSV Bronze, skipping type inference (keeping `STRING`) avoids the need for type widening entirely.

---

### 3. Why Use `CREATE TEMPORARY VIEW` Instead of `CREATE VIEW` for Intermediate Logic

* **Catalog Hygiene:** `CREATE VIEW` publishes to Unity Catalog, exposing internals to users/BI. `CREATE TEMPORARY VIEW` lives only in the pipeline execution graph—visible in UI lineage/DAG with metrics, without polluting the catalog.
* **Data Quality Constraints:** Can attach `CONSTRAINT ... EXPECT` rules directly to a `TEMPORARY VIEW` (unlike permanent views).
* **DRY Routing (Clean + Quarantine):** Compute validation flags (e.g., `is_valid`) once in a streaming `TEMPORARY VIEW`, then split into `clean` (`EXPECT (is_valid) ON VIOLATION DROP ROW`) and `quarantine` (`WHERE NOT is_valid`) without duplicating logic.

---

### 4. One-Off Migration Jobs in DAB vs. Manual Notebook Execution

* **What it is:** A DAB job resource **without a `schedule` block**, triggered manually via `databricks bundle run -t <target> <job_name>` for one-time migrations (e.g., backfilling a column).
* **Why DAB job over ad-hoc notebook:**
  * **Safe Multi-Env Promotion:** Same migration runs against correct catalogs via `-t prod` without copy-paste.
  * **Permissions/SP Ownership:** Prod often restricts human `ALTER TABLE`/`UPDATE`; only CI/CD Service Principal modifies prod.
  * **Auditability & Code Review:** Migrations go through Git PRs alongside pipeline code.
  * **Lifecycle Hygiene:** Remove the one-off job from bundle YAML after execution across all envs.

---

## Apache Kafka & Databricks Lakeflow Spark Declarative Pipelines (SDP) Streaming Notes

### 1. How Kafka Stores Messages

* **Append-only log, not a destructive queue:** Reading messages in Databricks does **not** delete
  them from Kafka topics (`dev_raw_events`, `prod_raw_events`).
* **Retention-based cleanup:** Messages remain in the topic until Kafka's retention window expires
  (e.g., 7 days or a size limit).
* **Offset tracking:** Databricks tracks progress by saving the last processed message sequence
  number (**offset**) in its internal checkpoint directory—not by removing messages from the broker.

---

### 2. Normal Pipeline Run (Incremental)

* **Kafka (`spark.readStream.format("kafka")`):** Resumes from the last saved checkpoint offset and
  ingests only newly arrived events.
* **Cloud Storage / R2 (`CREATE STREAMING TABLE`):** Auto Loader ingests only new CSV files added
  since the last run.
* **Downstream Tables (`AUTO CDC INTO` / Aggregations):** Processes only incremental updates from
  upstream streaming tables.

---

### 3. Full Refresh Behavior

Triggering a **Full Refresh** in a Lakeflow Spark Declarative Pipeline (SDP):

1. **Truncates** the target streaming tables (`raw_events`, `customers_scd2`, etc.).
2. **Deletes** saved streaming checkpoints (including Kafka offsets and Auto Loader state).
3. **Re-ingests from scratch:**
   * **Kafka (`startingOffsets = "earliest"`):** Re-reads all messages still available within
     Kafka's retention window. *(Note: Any messages older than the retention window are permanently
     gone and cannot be replayed.)*
   * **R2 / Object Storage:** Re-reads all files currently present in the source folder.

#### Useful Refresh Options in Databricks UI

* **Full refresh selection:** Allows resetting specific tables (e.g., `customers_scd2` and
  `aggregations`) without wiping historical Kafka events in `raw_events` that may have aged out of
  broker retention.
* **Reset streaming flow checkpoints:** Clears saved Kafka offsets so the stream re-reads messages
  **without** truncating existing rows in the target table.
* **Production safeguard:** Adding `TBLPROPERTIES ("pipelines.reset.allowed" = "false")` on a Bronze
  Kafka table prevents accidental data loss from full refreshes once historical data exceeds Kafka's
  retention window.

---

### 4. Selective Full Refresh (CLI & Operational Patterns)

#### When to Use

* **Breaking schema/type changes** downstream (e.g., `STRING` → `TIMESTAMP` where `ALTER TABLE ... SET TYPE` is not supported and manual DDL conflicts with pipeline state).
* **Corrupted Auto Loader schema checkpoint** (`_schemas`) from malformed headers.
* **Source bucket/path change** (e.g., UC Volume → R2) triggering `[CF_BUCKET_MISMATCH]`.

#### CLI Syntax

```bash
# Selective full refresh on specific tables only
databricks pipelines run <pipeline_id> --full-refresh "table:customer_updates_clean table:customers"

# Combined: incremental on upstream, full refresh on downstream target
databricks pipelines run \
  --refresh "table:bronze_table table:silver_clean" \
  --full-refresh "table:gold_scd2_target" \
  <pipeline_name>
```

* **`--full-refresh <selectors>`** resets checkpoints and truncates target tables before recomputing from scratch. When used alone, it **only** runs the specified selectors.
* **`--refresh <selectors>`** runs incremental updates (or initial materialization for new tables) without resetting existing checkpoints.

#### Operational Rules

1. **Never refresh upstream Bronze/Silver streaming tables in isolation.** Downstream streaming tables reading via `STREAM(...)` enforce append-only semantics and fail with `[DELTA_SOURCE_IGNORE_DELETE]` if upstream is truncated. Always refresh the **entire downstream streaming subgraph** together (Bronze → Clean/Quarantine → SCD Type 2 target), leaving independent branches (e.g., Kafka events) untouched.
2. **Document breaking changes** requiring selective full refresh in the PR description / commit message.
3. **`CF_BUCKET_MISMATCH`**: Auto Loader ties its RocksDB checkpoint to the exact bucket/source root. Changing the bucket (e.g., UC Volume → R2) throws this error on purpose to avoid conflating file offsets. Fix: run targeted `--full-refresh-selection <table_name>` on the affected table; upstream tables are **not** reset—new source updates flow into them normally.

---

### 5. Handling Schema Evolution in Production Without Full Refresh

In large-scale production (millions to billions of rows), Full Refresh during schema changes is avoided (slow, costly, raw files may be archived). Three core strategies:

1. **Additive-Only Changes:** Adding columns (`ADD COLUMN`) is handled incrementally (historical rows get `NULL`). Breaking type changes (e.g., `DATE` → `TIMESTAMP`) are avoided by introducing a new column (e.g., `process_ts`) and coalescing in Silver: `COALESCE(process_ts, CAST(process_date AS TIMESTAMP))`.
2. **Delta Lake Type Widening** (`delta.enableTypeWidening = true`): Metadata-only safe promotions (`INT` → `BIGINT`, `FLOAT` → `DOUBLE`, `DATE` → `TIMESTAMP`) without rewriting Parquet or resetting checkpoints.
3. **Schema-on-Read in Bronze (`STRING` / `VARIANT`):** Ingest raw CSV as `STRING` (`inferSchema => false`) or semi-structured as `VARIANT`, decoupling Bronze from upstream type changes; defer strict `CAST` to Silver.

---

## Structured Streaming — RocksDB State Store & Watermarked Deduplication

### 1. Why RocksDB State Store Exists

* **JVM Heap State Problem:** Stateful ops (`dropDuplicates`, `groupBy`, stream-stream joins) must remember keys across micro-batches. Default HDFS-backed state store keeps state in executor JVM memory → severe GC pauses and OOM at millions of keys.

* **RocksDB Solution:** Stores state off-heap on executor local NVMe SSDs, async checkpointing to cloud storage. Scales to hundreds of millions of keys with predictable latency.

* **Enabling in Databricks:**

  ```python
  spark.conf.set(
      "spark.sql.streaming.stateStore.providerClass",
      "com.databricks.sql.streaming.state.RocksDBStateStoreProvider",
  )
  ```

  *(Note: In Databricks Serverless / Lakeflow Declarative Pipelines, RocksDB is handled/optimized automatically.)*

---

### 2. The `dropDuplicates` + `withWatermark` State Eviction Trap

* **How Eviction Works:** Defining `.withWatermark("event_ts", "24 hours")` alone does **not** auto-cleanup state for `dropDuplicates` unless the watermark column is part of the deduplication key—or you use the watermark-aware deduplication API.

* **Unbounded State Growth (Trap):**

  ```python
  # Keeps all event_id keys forever because event_ts is not in the key
  df.withWatermark("event_ts", "24 hours").dropDuplicates(["event_id"])
  ```

* **Bounded State (Best Practices):**
  1. **Include watermark column in key** (when duplicates share exact timestamp):

     ```python
     df.withWatermark("event_ts", "24 hours").dropDuplicates(["event_id", "event_ts"])
     ```

  2. **Use `dropDuplicatesWithinWatermark`** (when duplicate `event_id`s may arrive with slightly different timestamps within watermark window):

     ```python
     df.withWatermark("event_ts", "24 hours").dropDuplicatesWithinWatermark(["event_id"])
     ```

---

## Unity Catalog Governance — Classic RLS, Column Masking & ABAC

### 1. Identity Resolution: Account-Level vs. System/Workspace Groups

* **Account-Level Groups Required:** UC `CREATE POLICY`, `GRANT`s, and `is_account_group_member()` UDF **only support Account-level groups** (`Source = Account`, e.g., `data_engineers`, `data_analysts`).
* **Built-in Workspace Groups Rejected:** Legacy workspace groups (`admins`, `users` with `Source = System`) fail in `CREATE POLICY` with `Workspace-local groups are unsupported`; `is_account_group_member('admins')` always `false`.
* **Targeting All Users (`account users`):** Use reserved backtick-quoted identifier `` `account users` `` (e.g., ``TO `account users` EXCEPT `data_engineers` ``).

---

### 2. No Automatic Owner/Admin Bypass

* **Exam & Production Rule:** Unlike standard `SELECT`/`MODIFY` privileges, **table/view owners and admins do NOT automatically bypass `ROW FILTER` or `COLUMN MASK`**.
* **Explicit Exceptions:** Bypass logic must be explicit in UDF (`is_account_group_member('data_engineers')`) or via `EXCEPT` clause in ABAC `CREATE POLICY`.
* **Handling `NULL` in Row Filters:** When filtering on `LEFT JOIN` columns (e.g., `customer_tier` for deleted/unmatched customers), wrap in `coalesce(customer_tier, '') != 'VIP'` so `NULL` comparisons don't evaluate to `UNKNOWN` (`FALSE`).

---

### 3. Combining Classic Governance & ABAC Without Conflicts

* **Non-Overlapping Constraint:** UC prohibits both Classic `COLUMN MASK` and ABAC `COLUMN MASK` on same column, or multiple active `ROW FILTER`s on same table.
* **Clean Separation Pattern:**
  1. **Classic `ROW FILTER`:** Declarative in MV DDL (`WITH ROW FILTER ... ON (country_code)`).
  2. **Classic `COLUMN MASK`:** Declarative in MV column list (`email STRING MASK ...`). *(Requires explicit column data types in MV column list.)*
  3. **ABAC `COLUMN MASK`:** Catalog-level policy (`ON CATALOG`) matching governed tags (`has_tag_value('pii', 'address')`) via `mask_pii`.
  4. **ABAC `ROW FILTER`:** Catalog-level policy matching governed tags (`has_tag_value('sensitivity', 'tier')`) via `filter_non_vip`.

---

### 4. Operational Nuances, Privileges & DAB Integration

* **Asynchronous `CREATE GOVERNED TAG` Propagation:** Governed tags are account-level. Creating a tag and immediately referencing it in `CREATE POLICY` in same script can fail with `Unknown tag policy key` due to control-plane cache lag. Isolate `CREATE GOVERNED TAG` + `GRANT ASSIGN ON GOVERNED TAG` into one-time admin bootstrap script (`setup_uc_grants.sql`).
* **Privileges for ABAC Policy Management:**
  * Creating catalog-level ABAC policies requires `MANAGE` on catalog (`GRANT MANAGE ON CATALOG ... TO `data_engineers``).
  * Child privilege `MANAGE ACCESS CONTROL` cannot be granted directly—exists solely to be revoked via ABAC `DENY` policies.
* **Non-Admin Consumer Access (`data_analysts`):** Beyond `USE CATALOG`, `USE SCHEMA`, `SELECT` on Gold views, analysts need **`Databricks SQL access`** entitlement and **`CAN USE`** on SQL Warehouse.
* **Parameterizing `sql_task` in DAB:** Standalone SQL scripts via DAB `sql_task` don't expand pipeline `${catalog}`/`${schema}` placeholders; pass explicit `parameters:` in YAML and bind via `USE CATALOG IDENTIFIER(:catalog_name); USE SCHEMA IDENTIFIER(:schema_name);`.

## Salesforce Integration (Lakeflow Connect) & Multi-Source SCD Type 2

### 1. Why `History tracking = OFF` in the Connector + `readChangeFeed = true`

When ingesting Salesforce `Contact` via a Lakeflow Connect managed ingestion pipeline, history management should be separated between the landing layer and the target Silver SCD2 dimension:

* **With `History tracking = ON` (SCD Type 2 in the connector):** The connector maintains history (`__START_AT`, `__END_AT`) directly inside the landing table (`sf_contact`). Since the downstream `customers` table already implements SCD Type 2 via `AUTO CDC`, enabling history tracking at the connector level introduces redundant versioning and conflicts with `__START_AT` / `__END_AT` system columns when merging R2 and Salesforce streams.
* **With `History tracking = OFF` (SCD Type 1 in the connector):** `sf_contact` is maintained as a current-state snapshot (one active row per `Id`), and incremental changes are applied in place by the connector via Delta `MERGE` (`UPDATE` / `DELETE`).

### 2. Reading Mutable Tables in Lakeflow Declarative Pipelines (Delta CDF)

By default, `STREAM <table>` in Spark Structured Streaming operates in **append-only** mode and expects only `INSERT` commits. As soon as the managed connector executes an in-place `MERGE` (`UPDATE` or `DELETE`) on `sf_contact`, a standard append-only stream fails with `DELTA_SOURCE_TABLE_IGNORE_CHANGES`.

To consume updates and deletes from a mutable landing table in SDP/DLT, enable **Delta Change Data Feed (CDF)** on the stream reader:

* **In SQL:** `FROM STREAM sf_contact WITH (readChangeFeed=true)` (documented under SDP `CREATE STREAMING TABLE` Read Options; note that `table_changes()` is batch-only and does not support the `STREAM` keyword).
* **In Python:** `spark.readStream.option("readChangeFeed", "true").table("sf_contact")`.
* **Filtering CDF Events:** For every updated row, CDF emits both `update_preimage` (before state) and `update_postimage` (after state). Downstream `AUTO CDC` flows must filter out `update_preimage` to avoid duplicate or out-of-order records:
  `WHERE _change_type IN ('insert', 'update_postimage', 'delete')`.

### 3. Merging Multiple Sources into a Single SCD Type 2 Table (`CREATE FLOW`)

To combine two independent ingestion streams (`r2` CSV and `salesforce` Contact) into a single target SCD2 table (`customers`) and a unified quarantine table (`customer_updates_quarantine`):

1. Declare the target streaming table without a query: `CREATE OR REFRESH STREAMING TABLE customers;`.
2. Attach a dedicated `CREATE FLOW <flow_name> AS AUTO CDC INTO customers ...` statement for each upstream source.
3. **Semantic Alignment:** Normalize both streams to a shared schema (`customer_id`, `full_name`, `first_name`, `last_name`, `email`, `phone`, `country_code`, `address`, `customer_tier`, `source`, `operation`, `process_date`) before entering `AUTO CDC`, mapping Salesforce `IsDeleted` to `operation` (`'DELETE'` / `'UPSERT'`) and using `SystemModstamp` as the `SEQUENCE BY process_date` cursor.
4. **Checkpoint Preservation:** Migrating an existing `AUTO CDC` target table to `CREATE STREAMING TABLE + CREATE FLOW` preserves existing streaming checkpoints without requiring a `Full Refresh`, provided the flow names and upstream `STREAMING TABLE` sources remain unchanged.

### 4. `TEMPORARY VIEW` vs `STREAMING TABLE` for Intermediate Layers (`*_clean`)

* **Storage & Compute Optimization:** Replacing intermediate `STREAMING TABLE` nodes (`customer_updates_clean`, `contacts_clean`) with `CREATE TEMPORARY VIEW ... (CONSTRAINT ... EXPECT (...) ON VIOLATION DROP ROW)` eliminates redundant Delta table materialization and storage overhead while preserving expectation metrics in the pipeline event log.
* **Checkpoint Behavior (`table_id` Binding):** Structured Streaming checkpoints bind strictly to the physical Delta `table_id` (UUID) of the immediate upstream Delta table. Converting an upstream `STREAMING TABLE` into a `TEMPORARY VIEW` shifts the stream's physical source to the grandparent Bronze table (`customer_updates`), triggering a `reading from an unexpected Delta table` error until a one-time `Full Refresh` is performed on the downstream `AUTO CDC` target (`customers`).

### 5. Automating Lakeflow Connect Deployment in DAB & CI/CD

* **Decoupled Secret Injection:** Unity Catalog Connections accept UC secret references (`{{secrets/catalog.schema.secret}}`). To keep the metastore-level `salesforce` connection decoupled from environment-specific catalogs (`prep_dev` vs `prep_prod`) without maintaining duplicate UC secrets, `client_secret` is injected from GitHub Secrets at deploy time via `jq` into `$RUNNER_TEMP` before calling `databricks connections create/update` (requiring `GRANT CREATE CONNECTION ON METASTORE` for the CI/CD Service Principal).
* **Schema Resolution in DAB:** Environment prefixes (`dev_<user>_`) are automatically applied by DAB only to top-level pipeline attributes (`name`, `schema`). Inside nested blocks (`configuration`, `destination_schema`), explicitly reference `${resources.schemas.default_schema.name}` so both `dev` and `prod` resolve to the prefixed schema.

## Lakebase Autoscaling & Synced Tables Notes

### 1. Unity Catalog Governance vs. Lakebase Synced Tables Trade-off

* **Platform Constraint:** Unity Catalog does not allow creating `postgres_synced_tables` on top of tables or Materialized Views that have Row-Level Security (RLS), Column Masks, or ABAC tags attached (`cannot have both row/column security and online materialized views`).
* **Why Standard SQL `VIEW`s Don't Work:** Databricks SQL standard `VIEW`s do not support `WITH ROW FILTER`, `MASK`, or `SET TAG` for ABAC policies. Calling masking/filtering UDFs directly inside a `VIEW`'s `SELECT` (Dynamic Views) bypasses storage duplication, but does not register governance policies in Unity Catalog metadata.
* **Chosen Architecture (Dual Gold Layer):**
  * **Base Gold MVs (`customers_current`, `customer_amount_by_date`, `customer_recent_transactions`):** Unmasked, no RLS/ABAC tags, restricted to `data_engineers`. Used as clean sources for Lakebase Synced Tables (user isolation is enforced at the FastAPI application layer).
  * **Governed Analytics Gold MVs (`*_governed`):** Duplicate Materialized Views carrying all Classic RLS, Column Masking, and ABAC tags for `data_analysts`. Trades minimal storage/compute duplication (negligible at small scale) for full native UC governance compliance.

### 2. Lakebase Autoscaling in Declarative Automation Bundles (DAB)

* **Resource Generation:** Use the Lakebase Autoscaling resource family (`postgres_projects`, `postgres_branches`, `postgres_roles`, `postgres_databases`, `postgres_endpoints`, `postgres_synced_tables`), not the legacy Provisioned resources (`database_instances`, `synced_database_tables`).
* **Auto-Provisioned Project Objects:** Creating a `postgres_projects` resource automatically provisions the default `production` branch (with `no_expiry: true`), a default `ENDPOINT_TYPE_READ_WRITE` (`primary`), and the default `databricks_postgres` database. Only `ENDPOINT_TYPE_READ_ONLY` needs to be declared explicitly if a dedicated RO endpoint is desired.
* **Dev / Prod Isolation on Free Edition (1 Project Quota):**
  * Protect the shared project with `lifecycle: prevent_destroy: true`.
  * Do not map `postgres_branches` 1:1 to DAB targets (`dev`/`prod`); keep Postgres branches for ephemeral copy-on-write testing (`databricks postgres create-branch`).
  * Isolate environments via separate Postgres databases (`customer_events_db_${bundle.target}`) under the `production` branch. Always set `postgres_database` explicitly (using underscores `_`), otherwise it defaults to `database_id` (which uses hyphens `-`).
* **Synced Tables & Shared Sync Pipeline:**
  * Data is stored physically in two places (UC source + Lakebase Postgres); the UC `synced_table_id` (`catalog.schema.table`, underscores only) acts as a metadata pointer/foreign table.
  * Multiple synced tables with the same `scheduling_policy` (e.g., `SNAPSHOT`) can share a single managed sync pipeline via `existing_pipeline_id: ${resources.postgres_synced_tables.<first_table>.status.pipeline_id}` and be triggered as a `pipeline_task` at the end of the main Databricks Job.
  * `SNAPSHOT` syncs replace data via partition swapping; secondary indexes and `GRANT` permissions in Postgres are preserved and automatically rebuilt after each full load.
* **Operational Caveats:**
  * DAB state is only updated after a successful deploy—if a deploy fails mid-way after creating a database, bind it via `databricks bundle deployment bind` or delete it before retrying.
  * Set `failOnDataLoss: false` on Kafka streaming reads (`02_events.py`) to prevent pipeline failures when Aiven Free Tier ages out unconsumed offsets during pauses.
