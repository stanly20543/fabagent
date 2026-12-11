# FabAgent — Day 3 Engineering Journal

## 1. Goal

Build a reliable and repeatable data ingestion process for semiconductor manufacturing data.

The pipeline should be able to:

* Ingest datasets into the Bronze layer.
* Store data in Parquet format.
* Upload data to MinIO object storage.
* Detect repeated input files using SHA-256 checksums.
* Maintain an ingestion manifest for traceability.
* Validate data quality before allowing downstream processing.
* Detect duplicate business keys and unexpected missing values.

The objective is to move beyond simply loading data and begin building a production-oriented data engineering pipeline.

---

## 2. Business Problem

Semiconductor manufacturing generates large volumes of data from different systems, including manufacturing execution systems, inspection equipment, and process-control systems.

A data platform must ensure that this data is reliable before using it for yield analysis, defect investigation, or process optimization.

Several problems can occur during ingestion:

1. The same source file may be processed multiple times.
2. A pipeline may fail halfway through execution and require a retry.
3. Files may change unexpectedly between ingestion runs.
4. Duplicate records may violate business-key constraints.
5. Missing measurements may affect downstream statistical analysis.
6. Engineers may have difficulty tracing a dataset back to its source.

Without appropriate controls, these problems can propagate into downstream analytical tables and produce misleading results.

FabAgent addresses these challenges by introducing ingestion tracking, file-integrity checks, and data-quality validation.

---

## 3. Data Sources

The Day 3 pipeline processes seven semiconductor manufacturing datasets.

| Dataset              | Purpose                                  |
| -------------------- | ---------------------------------------- |
| `lots`               | Manufacturing lot information            |
| `wafers`             | Wafer-level information                  |
| `products`           | Product definitions and attributes       |
| `lot_step_history`   | Manufacturing process-step history       |
| `spc_measurements`   | Statistical process-control measurements |
| `defect_inspections` | Inspection and defect information        |
| `final_test`         | Final manufacturing test results         |

These datasets provide the foundation for future analyses involving manufacturing history, process measurements, defects, and product quality.

The data is stored locally during preparation and validation, then uploaded to MinIO for use by downstream pipeline components.

---

## 4. Architecture

```text
Semiconductor Source Data
          |
          v
      Raw Layer
          |
          v
 Data Preparation
          |
          v
  Parquet Conversion
          |
          v
 Ingestion Controls
  - SHA-256 checksums
  - Idempotency checks
  - Ingestion manifest
          |
          v
 Data Quality Gate
  - Duplicate-key validation
  - Null-value validation
  - Schema and data checks
          |
          v
    Bronze Layer
          |
          v
        MinIO
          |
          v
 Downstream Processing
          |
          v
 Apache Iceberg
   (Day 4 onward)
```

The Raw layer preserves the source data, while the Bronze layer provides a structured foundation for downstream processing.

The Day 3 quality gate validates the datasets before they are accepted for downstream use.

---

## 5. What I Built

### 5.1 Data Ingestion and Parquet Conversion

Prepared seven semiconductor datasets and stored them in Parquet format.

Parquet is a columnar storage format that supports efficient analytical queries and works well with distributed processing frameworks such as Apache Spark.

The pipeline separates source data from the processed Parquet datasets, making the ingestion process easier to maintain and debug.

### 5.2 SHA-256 Checksums and Idempotency

Implemented checksum-based file identification as part of the ingestion controls.

SHA-256 produces a hash representing the contents of a file. Comparing checksums helps identify identical file contents and detect changes between ingestion attempts.

This provides a foundation for idempotent ingestion.

However, a checksum alone does not guarantee idempotency. The pipeline must also use an appropriate ingestion policy to prevent repeated processing from creating unintended duplicate data.

### 5.3 Ingestion Manifest

Created an ingestion manifest to record information about processed datasets.

The manifest includes information such as:

* Dataset name.
* Source filename.
* Destination object key.
* Row count.
* File size.
* SHA-256 checksum.
* Ingestion date and timestamp.
* Run ID.
* Processing status.

The manifest improves observability and traceability by providing a record of what was processed and the result of ingestion.

It also provides a foundation for troubleshooting failed runs and investigating unexpected data changes.

### 5.4 MinIO Object Storage

Uploaded the processed datasets to MinIO.

The Bronze objects use an ingestion-date-based directory structure, for example:

```text
s3://fabagent/bronze/lots/
    ingestion_date=2026-10-27/
        lots.parquet
```

This structure makes ingestion batches easier to locate and provides a basis for organizing historical data.

The path is an object-storage prefix rather than a physical directory in the traditional filesystem sense.

### 5.5 Data Quality Gate

Implemented validation to detect data-quality issues before downstream processing.

The checks include duplicate business keys and missing values in important fields.

During validation, I encountered two issues:

**Issue A: Duplicate records in `lot_step_history`**

The combination of `lot_id` and `step_seq` contained six duplicate-key records.

The validation identified repeated process-step keys that required investigation and correction.

**Issue B: Missing values in `spc_measurements`**

The `parameter_value` field contained 198 null values.

These records required investigation because missing measurements can affect statistical analysis and process monitoring.

I updated the data-generation logic to address the intended data-quality issues and reran the validation.

The validation subsequently passed, and the datasets were uploaded to MinIO.

An important engineering principle is that data-quality rules should reflect the meaning of the source data. In a production system, duplicate records and missing measurements should be investigated rather than automatically deleted or replaced without understanding their cause.

---

## 6. Design Decisions

### Decision 1: Use Parquet for processed datasets

**Reason:** Parquet provides columnar storage and efficient analytical data access.

It is a suitable format for the Spark-based processing pipeline planned for FabAgent.

### Decision 2: Use SHA-256 to identify file contents

**Reason:** Filenames alone cannot reliably identify file contents.

Checksums provide a content-based mechanism for detecting identical files and unexpected changes.

### Decision 3: Maintain an ingestion manifest

**Reason:** A pipeline needs more than the output files themselves.

The manifest records ingestion metadata and provides traceability when investigating failures or data discrepancies.

### Decision 4: Validate data before downstream processing

**Reason:** Invalid data can propagate into analytical tables and produce misleading results.

The quality gate helps prevent datasets that violate configured validation rules from progressing unnoticed.

### Decision 5: Separate object storage from table management

**Reason:** Storing Parquet files in MinIO does not, by itself, provide full table-management capabilities.

Day 3 establishes the ingestion foundation. Day 4 introduces Apache Iceberg to manage datasets as tables, including snapshots and table metadata.

---

## 7. Key Concepts Learned

### Idempotency

Repeated execution should produce the same intended result without introducing unintended duplicates.

### Data Integrity

Checksums help detect changes in file contents and support ingestion auditing.

### Data Lineage and Traceability

Ingestion metadata helps engineers understand where data came from, when it was processed, and which pipeline run handled it.

### Data Quality

Validation rules help identify duplicate keys, missing values, and other violations before data reaches downstream consumers.

### Object Storage

MinIO stores objects that can be accessed using S3-compatible APIs. Prefixes such as `bronze/lots/` organize related objects.

### Data Lakehouse

The ingestion pipeline provides the foundation for a lakehouse architecture. Apache Iceberg will add table-level management capabilities on top of the data stored in object storage.

---

## 8. Problems Encountered and Resolutions

### Problem 1: Duplicate business keys

**Observation:** Six duplicate-key records were detected in `lot_step_history` using `lot_id` and `step_seq`.

**Resolution:** Investigated the issue and updated the data-generation logic to resolve the intended duplicates before rerunning validation.

**Lesson learned:** A uniqueness constraint should reflect the business meaning of a record. Duplicate detection is only the first step; the engineer must determine whether the duplicates are legitimate or erroneous.

### Problem 2: Missing SPC measurements

**Observation:** The `spc_measurements.parameter_value` field contained 198 null values.

**Resolution:** Updated the data-generation logic to address the intended missing values and reran the quality gate.

**Lesson learned:** Missing measurements should be handled according to explicit data-quality requirements. Automatically replacing all nulls with zero would be unsafe because zero can represent a genuine measurement.

### Result

All configured validation checks passed, and the datasets were successfully uploaded to MinIO.

---

## 9. What I Learned

Day 3 helped me understand that reliable data engineering requires more than moving files from one storage system to another.

A dependable pipeline must track its inputs, identify repeated ingestion attempts, validate data, and provide enough metadata to investigate failures.

I also learned that file-level integrity checks and table-level data-quality checks address different problems.

* Checksums help identify file-content changes.
* Idempotency controls prevent unintended repeated processing.
* Ingestion manifests record ingestion activity.
* Data-quality checks detect invalid or unexpected records.
* Apache Iceberg will provide table-level metadata and snapshot management in the next stage.

Together, these concepts provide a stronger foundation for building recoverable and maintainable data pipelines.

---

## 10. Next Step — Day 4: Apache Iceberg

The next milestone is to introduce Apache Iceberg into the FabAgent pipeline.

The planned architecture is:

```text
MinIO Bronze Data
        |
        v
   Apache Spark
        |
        v
  Apache Iceberg
        |
        ├── Table metadata
        ├── Snapshots
        └── Manifest files
        |
        v
      MinIO

PostgreSQL
    |
    └── Iceberg JDBC catalog information
```

The Day 4 objectives are to:

1. Configure the Iceberg runtime for Spark.
2. Configure the JDBC catalog backed by PostgreSQL.
3. Read a Bronze Parquet dataset from MinIO.
4. Create the `fabagent.bronze.lots` Iceberg table.
5. Compare the source and target row counts.
6. Inspect Iceberg snapshot metadata.
7. Verify that the table's data and metadata are stored correctly.

The goal is to move from managing individual Parquet files to managing data as a table with explicit metadata and snapshot history.
