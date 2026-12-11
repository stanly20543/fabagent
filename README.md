# FabAgent

## Semiconductor Data Platform & AI Agent

FabAgent is an end-to-end semiconductor data platform designed to process
manufacturing, equipment, SPC, defect, and yield data.

## Structure
```
FabAgent/
     ├── README.md
     ├── docker-compose.yaml
     ├── Dockerfile
     ├── Dockerfile.spark
     ├── requirements.txt
     ├── docs/
     |    └── interview/  
     |          ├── day01.md
     |          ├── day02.md
     ├── src/
     |    ├── csv_to_parquet.py
     |    └── upload_minio.py
     ├── tests/
     ├── infrastructure/
     ├── scripts/
     |    └── generate_data.py
     └── .gitignore
```
## Problem

Semiconductor manufacturing generates large volumes of heterogeneous data
from equipment, process steps, SPC measurements, defect inspections, and
final test results.

FabAgent aims to build a reliable data platform that can:

- ingest manufacturing data
- process batch and streaming data
- provide analytical data models
- detect equipment/process anomalies
- support AI-powered yield investigation

## Architecture
```
                    ┌───────────────┐
                    │   Equipment   │
                    └───────┬───────┘
                            │
                            ▼
                       Data Source
                            │
                  ┌─────────┴─────────┐
                  ▼                   ▼
               Batch              Streaming
                  │                   │
                  ▼                   ▼
                Spark              Kafka
                  │                   │
                  └─────────┬─────────┘
                            ▼
                       Data Lake
                            │
                            ▼
                         Iceberg
                            │
                            ▼
                           dbt
                            │
                            ▼
                       Data Mart
```
## Data Sources

## Technology Stack

## Project Goals

## Roadmap

## Getting Started

