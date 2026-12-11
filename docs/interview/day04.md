# Day 4 — Apache Iceberg Integration, Time Travel & Idempotent MERGE

## 1. Day 4 Objectives

The goal of Day 4 is to integrate Apache Iceberg into the FabAgent data platform and understand how Iceberg manages table metadata, snapshots, and incremental data modifications.

### Learning objectives

- Integrate Apache Spark with Apache Iceberg.
- Configure MinIO as Iceberg's object storage.
- Configure PostgreSQL as the Iceberg JDBC catalog.
- Create and query Iceberg tables.
- Understand Iceberg snapshots and metadata tables.
- Perform Time Travel queries.
- Use `MERGE INTO` for incremental inserts and updates.
- Understand idempotent data processing.
- Optimize MERGE operations by filtering unchanged records.
- Analyze physical data-file changes through Iceberg metadata.

---

## 2. Platform Architecture

### Technology stack

| Component | Technology | Version / Configuration |
|---|---|---|
| Processing engine | Apache Spark | 4.0.1 |
| Table format | Apache Iceberg | 1.11.0 |
| Object storage | MinIO | S3-compatible |
| Catalog database | PostgreSQL | 16 |
| Programming language | Python / PySpark / SQL | — |
| Container platform | Docker Compose | — |
| Java | OpenJDK | 17 |
| Scala | Scala | 2.13.16 |

### Architecture overview

```text
                  FabAgent Data Platform
                            |
                            v
                  Apache Spark 4.0.1
                            |
                            v
                    Apache Iceberg
                            |
              +-------------+-------------+
              |                           |
              v                           v
       PostgreSQL 16                  MinIO
       JDBC Catalog                Object Storage
              |                           |
              |                           |
       Table metadata              Actual data files
       Namespace metadata          Parquet files
       Catalog information        Iceberg manifests
                                   Snapshot metadata
```

### Component responsibilities

**Apache Spark**

- Executes distributed data processing.
- Reads and writes Parquet data.
- Executes Iceberg SQL operations.
- Performs MERGE, UPDATE, INSERT, and DELETE operations.

**Apache Iceberg**

- Provides table format and metadata management.
- Tracks table snapshots.
- Manages schema and partition evolution.
- Supports Time Travel.
- Tracks data files and manifests.
- Supports atomic table updates.

**MinIO**

- Stores actual Parquet data files.
- Stores Iceberg metadata files and manifests.
- Provides S3-compatible object storage.

**PostgreSQL**

- Stores Iceberg JDBC catalog metadata.
- Helps Spark locate and manage Iceberg tables.
- Does not store the actual Parquet data.

Important distinction:

> PostgreSQL is the catalog database, MinIO is the object storage, and Iceberg is the table format and metadata management layer.

---

## 3. Environment Configuration

### Docker services

| Service | Container | Port |
|---|---|---|
| Spark Master | spark-master | 7077 / 8081 |
| MinIO | minio | 9000 / 9001 |
| PostgreSQL | analytics_postgresql | 5433 (host) / 5432 (container) |

Docker network:

```text
fabagent_airflow-spark-net
```

Internal service endpoints:

```text
MinIO:
http://minio:9000

PostgreSQL:
jdbc:postgresql://analytics_postgres:5432/analytics
```

### Required JAR dependencies

The following JARs were verified in `/opt/spark/jars`:

```text
iceberg-aws-bundle-1.11.0.jar
iceberg-spark-runtime-4.0_2.13-1.11.0.jar
postgresql-42.7.8.jar
hadoop-aws-3.4.1.jar
bundle-2.24.6.jar
hadoop-client-api-3.4.1.jar
```

### AWS region configuration

MinIO is not AWS S3, but Iceberg's AWS SDK-based S3 client still requires a region configuration.

```bash
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1
```

The region is used for S3 client configuration. It does not mean MinIO is hosted in AWS.

---

## 4. Launch Spark SQL with Iceberg

Run the following command inside the Linux Docker environment where Spark and the required JARs are available.

```bash
spark-sql \
  --conf spark.driver.extraJavaOptions=-Daws.region=us-east-1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.fabagent=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.fabagent.type=jdbc \
  --conf spark.sql.catalog.fabagent.uri=jdbc:postgresql://analytics_postgres:5432/analytics \
  --conf spark.sql.catalog.fabagent.jdbc.user=dbt \
  --conf spark.sql.catalog.fabagent.jdbc.password=dbt \
  --conf spark.sql.catalog.fabagent.jdbc.schema-version=V1 \
  --conf spark.sql.catalog.fabagent.warehouse=s3://fabagent/warehouse \
  --conf spark.sql.catalog.fabagent.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.fabagent.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.fabagent.s3.access-key-id=minio \
  --conf spark.sql.catalog.fabagent.s3.secret-access-key=minio123 \
  --conf spark.sql.catalog.fabagent.s3.path-style-access=true \
  --conf spark.sql.catalog.fabagent.s3.region=us-east-1
```

Note: The credentials above are the local development credentials used in this project. Production credentials should be managed through secrets or environment variables.

### Verify the catalog

```sql
SHOW NAMESPACES IN fabagent;
```

Expected namespaces:

```text
bronze
sandbox
```

Check available Bronze tables:

```sql
SHOW TABLES IN fabagent.bronze;
```

Expected table:

```text
lots
```

Verify the source table:

```sql
SELECT COUNT(*)
FROM fabagent.bronze.lots;
```

Expected:

```text
60
```

---

## 5. Understand the Bronze Iceberg Table

The existing Bronze table:

```text
fabagent.bronze.lots
```

Schema:

| Column | Data type |
|---|---|
| lot_id | STRING |
| product_id | STRING |
| lot_type | STRING |
| priority | BIGINT |
| wafer_count | BIGINT |
| lot_start_date | STRING |

The table contains 60 records from the previous ingestion process.

### Inspect table metadata

```sql
SELECT *
FROM fabagent.bronze.lots.snapshots;
```

```sql
SELECT *
FROM fabagent.bronze.lots.history;
```

Initial snapshot:

```text
snapshot_id:
3621504170684288581

operation:
append
```

The first snapshot represents the initial data ingestion into the Bronze Iceberg table.

---

## 6. Experiment 1 — Iceberg Time Travel

The first experiment demonstrates how Iceberg maintains historical table versions.

To avoid modifying the original Bronze table, create a separate sandbox table.

### Step 1: Create a test table

```sql
CREATE TABLE fabagent.sandbox.lots_time_travel
USING iceberg
AS
SELECT *
FROM fabagent.bronze.lots;
```

Verify:

```sql
SELECT COUNT(*)
FROM fabagent.sandbox.lots_time_travel;
```

Expected:

```text
60
```

### Step 2: Insert a new record

```sql
INSERT INTO fabagent.sandbox.lots_time_travel
VALUES (
    'LOT_TEST_001',
    'PRD-A100',
    'Production',
    1,
    25,
    '2026-11-25'
);
```

The table now contains 61 records.

### Step 3: Inspect snapshot history

```sql
SELECT
    snapshot_id,
    parent_id,
    operation,
    committed_at,
    summary
FROM fabagent.sandbox.lots_time_travel.snapshots
ORDER BY committed_at;
```

Observed snapshots:

| Snapshot ID | Operation | Records added |
|---|---|---:|
| 927562141563413338 | append | 60 |
| 4571825707320706939 | append | 1 |

### Step 4: Query historical data

Read the original 60-row version:

```sql
SELECT *
FROM fabagent.sandbox.lots_time_travel
VERSION AS OF 927562141563413338;
```

Read the newer version:

```sql
SELECT *
FROM fabagent.sandbox.lots_time_travel
VERSION AS OF 4571825707320706939;
```

### Key learning

Iceberg Time Travel allows users to query historical table states without manually copying or maintaining separate table versions.

This is useful for:

- Data auditing.
- Reproducing previous analytical results.
- Investigating incorrect data ingestion.
- Comparing historical table states.
- Recovering from data processing errors.

---

## 7. Experiment 2 — Incremental MERGE INTO

The next experiment demonstrates how to update existing lot records and insert new lots.

### Step 1: Create a staging table

```sql
CREATE TABLE fabagent.sandbox.lots_updates (
    lot_id STRING,
    product_id STRING,
    lot_type STRING,
    priority BIGINT,
    wafer_count BIGINT,
    lot_start_date STRING
)
USING iceberg;
```

### Step 2: Insert source records

```sql
INSERT INTO fabagent.sandbox.lots_updates
VALUES
(
    'LOT2500',
    'PRD-C300',
    'Production',
    1,
    25,
    '2025-01-29'
),
(
    'LOT2501',
    'PRD-A100',
    'Production',
    2,
    25,
    '2025-02-05'
),
(
    'LOT_NEW_001',
    'PRD-B200',
    'Hot_Lot',
    1,
    30,
    '2026-11-25'
);
```

The source contains:

- Two existing lots requiring updates.
- One new lot requiring insertion.

### Step 3: Execute MERGE

```sql
MERGE INTO fabagent.sandbox.lots_time_travel AS target

USING fabagent.sandbox.lots_updates AS source

ON target.lot_id = source.lot_id

WHEN MATCHED THEN UPDATE SET
    target.product_id = source.product_id,
    target.lot_type = source.lot_type,
    target.priority = source.priority,
    target.wafer_count = source.wafer_count,
    target.lot_start_date = source.lot_start_date

WHEN NOT MATCHED THEN INSERT (
    lot_id,
    product_id,
    lot_type,
    priority,
    wafer_count,
    lot_start_date
)
VALUES (
    source.lot_id,
    source.product_id,
    source.lot_type,
    source.priority,
    source.wafer_count,
    source.lot_start_date
);
```

### Step 4: Verify the result

```sql
SELECT *
FROM fabagent.sandbox.lots_time_travel
WHERE lot_id IN (
    'LOT2500',
    'LOT2501',
    'LOT_NEW_001'
);
```

Expected logical result:

| lot_id | product_id | priority | wafer_count |
|---|---|---:|---:|
| LOT2500 | PRD-C300 | 1 | 25 |
| LOT2501 | PRD-A100 | 2 | 25 |
| LOT_NEW_001 | PRD-B200 | 1 | 30 |

Total records:

```sql
SELECT COUNT(*)
FROM fabagent.sandbox.lots_time_travel;
```

Expected:

```text
62
```

---

## 8. Experiment 3 — Test MERGE Idempotency

### What is idempotency?

An operation is idempotent when repeating the same operation with the same input produces the same logical result.

For data engineering, this is important because pipelines may be retried after failures.

For example:

```text
First execution:
Source data -> Target table

Second execution:
Same source data -> Same target table

Expected:
No duplicate records
No unintended data changes
```

### Step 1: Execute the same MERGE again

Run the MERGE statement from Experiment 2 without changing the source records.

### Step 2: Inspect snapshot history

```sql
SELECT
    snapshot_id,
    operation,
    summary['added-records'] AS added_records,
    summary['deleted-records'] AS deleted_records,
    summary['added-data-files'] AS added_files,
    summary['deleted-data-files'] AS deleted_files,
    summary['total-records'] AS total_records
FROM fabagent.sandbox.lots_time_travel.snapshots
ORDER BY committed_at;
```

Observed history:

| Snapshot ID | Operation | Added records | Deleted records | Total records |
|---|---|---:|---:|---:|
| 927562141563413338 | append | 60 | NULL | 60 |
| 4571825707320706939 | append | 1 | NULL | 61 |
| 2804030038467326111 | overwrite | 61 | 60 | 62 |
| 7405528747095343923 | overwrite | 61 | 61 | 62 |
| 1027242251149658999 | overwrite | 61 | 61 | 62 |

### Step 3: Understand the result

The logical record count remained 62, but the MERGE operations replaced the existing data file.

This demonstrated an important distinction:

**Logical idempotency does not necessarily mean physical no-op execution.**

The data was logically unchanged, but Spark and Iceberg still performed physical data-file rewrites.

### Step 4: Compare source and target values

```sql
SELECT
    s.lot_id,
    t.priority AS target_priority,
    s.priority AS source_priority,
    t.wafer_count AS target_wafer_count,
    s.wafer_count AS source_wafer_count
FROM fabagent.sandbox.lots_updates s
JOIN fabagent.sandbox.lots_time_travel t
    ON s.lot_id = t.lot_id;
```

Check for differences:

```sql
SELECT COUNT(*) AS changed_records
FROM fabagent.sandbox.lots_updates s
JOIN fabagent.sandbox.lots_time_travel t
    ON s.lot_id = t.lot_id
WHERE
    NOT (t.product_id <=> s.product_id)
    OR NOT (t.lot_type <=> s.lot_type)
    OR NOT (t.priority <=> s.priority)
    OR NOT (t.wafer_count <=> s.wafer_count)
    OR NOT (t.lot_start_date <=> s.lot_start_date);
```

Observed:

```text
changed_records = 0
```

The `<=>` operator is Spark SQL's null-safe equality operator.

Unlike `=`, it treats two NULL values as equal.

However, null-safe comparison alone does not prevent a MERGE from rewriting files.

---

## 9. Experiment 4 — Optimize MERGE by Filtering Unchanged Records

### Objective

Prevent unchanged source records from entering the MERGE operation.

Instead of sending all source records into MERGE, first compare the source with the target and retain only:

1. New records.
2. Existing records with changed values.

### Step 1: Create an isolated test table

```sql
CREATE TABLE fabagent.sandbox.lots_merge_idempotency_test
USING iceberg
AS
SELECT *
FROM fabagent.sandbox.lots_time_travel;
```

Initial row count:

```sql
SELECT COUNT(*)
FROM fabagent.sandbox.lots_merge_idempotency_test;
```

Expected:

```text
62
```

### Step 2: Execute filtered MERGE

```sql
MERGE INTO fabagent.sandbox.lots_merge_idempotency_test AS target

USING (
    SELECT s.*
    FROM fabagent.sandbox.lots_updates s

    LEFT JOIN fabagent.sandbox.lots_merge_idempotency_test t
        ON s.lot_id = t.lot_id

    WHERE
        t.lot_id IS NULL
        OR NOT (t.product_id <=> s.product_id)
        OR NOT (t.lot_type <=> s.lot_type)
        OR NOT (t.priority <=> s.priority)
        OR NOT (t.wafer_count <=> s.wafer_count)
        OR NOT (t.lot_start_date <=> s.lot_start_date)

) AS source

ON target.lot_id = source.lot_id

WHEN MATCHED THEN UPDATE SET
    target.product_id = source.product_id,
    target.lot_type = source.lot_type,
    target.priority = source.priority,
    target.wafer_count = source.wafer_count,
    target.lot_start_date = source.lot_start_date

WHEN NOT MATCHED THEN INSERT (
    lot_id,
    product_id,
    lot_type,
    priority,
    wafer_count,
    lot_start_date
)
VALUES (
    source.lot_id,
    source.product_id,
    source.lot_type,
    source.priority,
    source.wafer_count,
    source.lot_start_date
);
```

### Step 3: Inspect the snapshot

```sql
SELECT
    snapshot_id,
    operation,
    summary
FROM fabagent.sandbox.lots_merge_idempotency_test.snapshots
ORDER BY committed_at;
```

Observed initial snapshot:

```text
5223360901107000150
operation: append
total-records: 62
total-data-files: 1
```

Observed filtered MERGE snapshot:

```text
563118042766357027
operation: overwrite
changed-partition-count: 0
manifests-created: 0
manifests-kept: 1
manifests-replaced: 0
total-data-files: 1
total-records: 62
```

### Step 4: Interpret the result

The filtered MERGE still created a snapshot, but it did not rewrite the data file.

Important metadata:

| Metadata | Value |
|---|---:|
| changed-partition-count | 0 |
| manifests-created | 0 |
| manifests-kept | 1 |
| manifests-replaced | 0 |
| total-data-files | 1 |
| total-records | 62 |

This demonstrates a physical data-file no-op.

It is not a completely snapshot-free transaction: Iceberg still committed a new snapshot.

### Key learning

Filtering unchanged records before MERGE can avoid unnecessary data-file rewrites.

This is particularly valuable when processing large daily datasets where most records have not changed.

---

## 10. Experiment 5 — Verify Genuine Updates Still Work

An optimization must not prevent real changes from being processed.

The next test modifies an existing source record.

### Step 1: Update the source

```sql
UPDATE fabagent.sandbox.lots_updates
SET wafer_count = 30
WHERE lot_id = 'LOT2500';
```

Previously:

```text
LOT2500 wafer_count = 25
```

New value:

```text
LOT2500 wafer_count = 30
```

### Step 2: Run the filtered MERGE again

Execute the filtered MERGE from Experiment 4 without changing its logic.

The comparison detects that `LOT2500` has changed and includes it in the MERGE source.

### Step 3: Inspect the latest snapshot

```sql
SELECT
    snapshot_id,
    operation,
    summary
FROM fabagent.sandbox.lots_merge_idempotency_test.snapshots
ORDER BY committed_at DESC
LIMIT 1;
```

Observed snapshot:

```text
snapshot_id:
563583302188569863

operation:
overwrite

added-data-files:
1

deleted-data-files:
1

added-records:
62

deleted-records:
62

changed-partition-count:
1

manifests-created:
2

manifests-replaced:
1

total-data-files:
1

total-records:
62
```

### Step 4: Interpret the result

The MERGE correctly detected the changed record.

Iceberg replaced the previous 62-record data file with a new 62-record data file containing the updated value.

The total row count remained 62 because this was an update, not an insertion.

The actual updated value should be verified with:

```sql
SELECT
    lot_id,
    wafer_count
FROM fabagent.sandbox.lots_merge_idempotency_test
WHERE lot_id = 'LOT2500';
```

Expected:

```text
LOT2500    30
```

### Key learning

The filtered MERGE strategy successfully demonstrates both:

- Unchanged records: no data-file rewrite.
- Changed records: data-file rewrite and updated table data.

This is the desired behavior for an incremental ingestion process.

---

## 11. Comparison of MERGE Strategies

| Behavior | Direct MERGE | Filtered MERGE |
|---|---|---|
| Unchanged source records | Rewrites data file in this experiment | Preserves existing data file |
| Changed source records | Updates records | Updates records |
| New source records | Inserts records | Inserts records |
| Duplicate prevention | Depends on merge key and source uniqueness | Depends on merge key and source uniqueness |
| Snapshot creation | Observed | Observed |
| Unnecessary file rewrites | Observed | Avoided in the no-change test |

### Important production considerations

1. The source must contain at most one record per target business key. Duplicate source keys can cause MERGE ambiguity or failures.
2. The comparison must include every business-relevant column that should trigger an update.
3. The business key must be stable and unique.
4. Null-safe comparison is important when nullable fields are involved.
5. The filtering strategy shown here is a learning implementation. For large datasets, consider hash-based change detection, partition pruning, and incremental source processing.
6. Iceberg may rewrite files containing unchanged rows when a genuine update affects a file. This is expected behavior for copy-on-write operations.
7. Snapshot creation and data-file rewriting are separate concepts.

---

## 12. Day 4 Troubleshooting Notes

### Issue 1: Spark could not initialize the S3 client because the AWS region was missing

**Symptom**

The AWS SDK region provider chain could not find a region.

**Solution**

Set the region explicitly:

```bash
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1
```

Also configure:

```text
spark.driver.extraJavaOptions=-Daws.region=us-east-1
```

### Issue 2: JDBC catalog initialization required a schema version

**Symptom**

Iceberg JDBC catalog initialization failed.

**Solution**

Add:

```text
spark.sql.catalog.fabagent.jdbc.schema-version=V1
```

### Issue 3: Docker service connectivity

**Symptom**

Spark could not reach MinIO or PostgreSQL.

**Solution**

Use Docker network service names rather than host-local addresses:

```text
http://minio:9000
jdbc:postgresql://analytics_postgres:5432/analytics
```

Verify connectivity from the relevant container.

### Issue 4: MERGE repeatedly rewrote data files

**Symptom**

Snapshot history showed:

```text
operation = overwrite
added-data-files = 1
deleted-data-files = 1
```

Even though the target and source records were identical.

**Solution**

Filter unchanged records in the source subquery before executing MERGE.

### Issue 5: Understanding Iceberg snapshot operations

**Symptom**

The MERGE created a new snapshot with:

```text
operation = overwrite
```

This was initially interpreted as evidence that records had changed.

**Solution**

Inspect the full snapshot summary rather than relying only on `operation`.

Useful metadata fields:

```text
added-records
deleted-records
added-data-files
deleted-data-files
changed-partition-count
manifests-created
manifests-kept
manifests-replaced
total-data-files
total-records
```

---

## 13. Day 4 Final Checklist

- [x] Configure Spark with Iceberg extensions.
- [x] Connect Spark to PostgreSQL JDBC catalog.
- [x] Connect Iceberg to MinIO.
- [x] Verify Bronze Iceberg table.
- [x] Inspect snapshots and table history.
- [x] Create sandbox Iceberg tables.
- [x] Perform Time Travel queries.
- [x] Create a staging table.
- [x] Execute MERGE for updates and inserts.
- [x] Test repeated MERGE execution.
- [x] Identify unnecessary data-file rewrites.
- [x] Implement source-side change filtering.
- [x] Verify a no-change MERGE preserves the existing data file.
- [x] Verify a changed record triggers a data-file rewrite.
- [x] Inspect snapshot metadata and record counts.

---

## 14. Day 4 Engineering Takeaways

The most important lessons from Day 4:

**1. Iceberg is more than a file format.**

It provides table-level metadata management, snapshots, schema evolution, and transactional data operations.

**2. Catalog and storage are separate responsibilities.**

PostgreSQL stores catalog metadata, while MinIO stores the actual table files and Iceberg metadata objects.

**3. Time Travel is based on snapshots.**

A snapshot represents a consistent historical state of an Iceberg table.

**4. Logical idempotency and physical efficiency are different.**

A pipeline can produce the same logical records repeatedly while still performing unnecessary data-file rewrites.

**5. Change detection improves incremental processing.**

Filtering unchanged records before MERGE can reduce unnecessary writes and storage I/O.

**6. Metadata inspection is essential for understanding performance.**

Snapshot summaries help distinguish logical data changes from physical file operations.

---

## 15. Day 4 Completion

Day 4 established the foundation for using Apache Iceberg as the table format in FabAgent.

The project now has a working integration among:

```text
Apache Spark
    |
Apache Iceberg
    |
    +---- PostgreSQL JDBC Catalog
    |
    +---- MinIO Object Storage
```

The next stage can build on this foundation by implementing more realistic Bronze-to-Silver transformations, data-quality checks, and incremental processing.

**Suggested next milestone: Day 5 — Build a reliable Bronze-to-Silver transformation pipeline using Spark and Iceberg.**
