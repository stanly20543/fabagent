# Day 01 — Project Foundation

## Goal

### Build the foundation of FabAgent.

## Business Problem

...

## Domain

...

## Architecture

...

## Data Sources

...

## Design Decisions

### Why not MySQL?

...

### Why Lakehouse?

...

## What I Learned



### Q1

### What is the difference between a Data Lake, Data Warehouse, and Data Lakehouse?
**Data Warehouse** — structured, governed analytics
    Stores cleaned, modeled, structured data.
    Uses schema‑on‑write: data must fit a predefined schema before loading.
    Provides fast SQL performance, strong governance, and consistent BI results.
    Typically proprietary storage + SQL engine (e.g., Snowflake, BigQuery, Redshift).

**Data Lake** — raw, flexible storage
    Stores raw data of any shape: structured, semi‑structured, unstructured.
    Uses schema‑on‑read: structure applied only when querying.
    Built on cheap object storage (S3, GCS, ADLS).
    Great for ML, exploration, and massive scale — but can degrade into a data swamp without governance.

**Data Lakehouse** — lake + warehouse guarantees
    Stores raw files in a lake plus a table format layer (Iceberg, Delta Lake, Hudi).
    Adds ACID transactions, schema enforcement, time travel, indexing, and multi‑engine access.
    One copy of data supports BI + ML + streaming.

### Q2

### Why would you use Kafka for semiconductor equipment data?

Kafka is used in semiconductor equipment data pipelines because it provides:

High‑volume ingestion + durable buffering + decoupling + replay + edge‑to‑cloud streaming + compatibility with industrial protocols + real‑time processing.

### Q3

### Why shouldn't we simply store all raw equipment data in MySQL?
-Too much data (MySQL cannot ingest millions of rows/sec)
-Too fast (real‑time telemetry overwhelms OLTP engines)
-Too unstructured (schema changes break MySQL)
-Too expensive (storage + indexing overhead)
-Wrong query model (analytics vs transactions)
-No streaming guarantees (no replay, no buffering, no fan‑out)