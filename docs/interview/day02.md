# Day 02 — Lakehouse Foundation

## Goal

### Build the first Lakehouse storage layer for FabAgent.

## Business Problem

...

## Domain

...

## Architecture

```text
CSV
 ↓
Parquet
 ↓
MinIO
 ↓
Iceberg
```

## Data Sources

...

## Design Decisions

### Why not MySQL?

...

### Why Lakehouse?

...

## What I Learned



### Q1

### Why is Parquet more suitable than CSV for analytical workloads?
- Columnar Storage
- Predicate Pushdown
- Compression & Encoding
- Schema & Types

### Q2

### Why would you use Kafka for semiconductor equipment data?
1. **Handles extreme sensor throughput** Kafka is designed for high‑volume streaming
2. **Durable buffering protects against downstream slowdowns**  Kafka stores events durably
3. **Decouples OT equipment from IT analytics** Kafka enables One ingestion → many consumers
4. **Enables real‑time quality and anomaly detection** Kafka supports real‑time evaluation of streaming data
5. **Supports edge‑to‑cloud streaming architectures** Kafka is used as an edge‑to‑cloud fabric, keeping deterministic processing near the tool while replicating streams to cloud storage for long‑term analytics.
6. **Replayability for ML and yield engineering** Kafka’s event log allows rewind and reprocessing,

### Q3

### Why shouldn't we simply store all raw equipment data in MySQL?
1. **MySQL cannot sustain high‑frequency sensor ingestion**
2. **Storage explodes — 10× to 12× larger than time‑series**
3. **Time‑range queries become painfully slow**
4. **Schema rigidity breaks with evolving sensor formats**
5. **MySQL’s ACID model is wasted on append‑only telemetry**
6. **Operational pain: partitions, sharding, and maintenance**
