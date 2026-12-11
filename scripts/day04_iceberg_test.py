from pyspark.sql import SparkSession

SOURCE_PATH = (
    "s3a://fabagent/bronze/lots/"
    "ingestion_date=2026-10-27/lots.parquet"
)

TABLE_NAME = "fabagent.bronze.lots"

spark = SparkSession.builder.appName(
    "FabAgent-Day04-Iceberg"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    print("\n=== Step 1: Read source Parquet from MinIO ===")

    source_df = spark.read.parquet(SOURCE_PATH)

    source_count = source_df.count()

    print(f"Source rows: {source_count}")
    source_df.printSchema()

    print("\n=== Step 2: Create Iceberg namespace ===")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS fabagent.bronze")

    print("\n=== Step 3: Create Iceberg table ===")

    if not spark.catalog.tableExists(TABLE_NAME):
        (
            source_df.writeTo(TABLE_NAME)
            .using("iceberg")
            .create()
        )

        print(f"Created Iceberg table: {TABLE_NAME}")
    else:
        print(f"Table already exists: {TABLE_NAME}")
        print("Skipping creation to preserve existing table data.")

    print("\n=== Step 4: Query Iceberg table ===")

    result_df = spark.table(TABLE_NAME)
    result_count = result_df.count()

    print(f"Source rows:  {source_count}")
    print(f"Iceberg rows: {result_count}")

    if source_count != result_count:
        raise RuntimeError(
            "Row-count mismatch between source and Iceberg table."
        )

    print("\n=== Step 5: Inspect Iceberg metadata ===")

    result_df.show(5, truncate=False)

    spark.sql(
        f"SELECT * FROM {TABLE_NAME}.snapshots"
    ).show(truncate=False)

    print("\nSUCCESS: Iceberg table created and verified.")

    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS fabagent.sandbox
    """)

    spark.sql("""
        CREATE TABLE fabagent.sandbox.lots_incremental_lab
        USING iceberg
        AS SELECT *
        FROM fabagent.bronze.lots
    """)

    print("Incremental test table created.")

    spark.table(
        "fabagent.sandbox.lots_incremental_lab"
    ).count()

    spark.sql("""
        INSERT INTO fabagent.sandbox.lots_incremental_lab
        VALUES (
            'LOT_TEST_0001',
            'PRD-C300',
            'EngineeringTest',
            1,
            25,
            '2026-11-10 00:00:00'
        )
    """)

    spark.sql("""
        SELECT
            committed_at,
            snapshot_id,
            operation,
            summary['added-records'] AS added_records,
            summary['total-records'] AS total_records
        FROM fabagent.sandbox.lots_incremental_lab.snapshots
        ORDER BY committed_at
    """).show(truncate=False)

finally:
    spark.stop()


# /opt/spark/bin/spark-submit \
# --master spark://spark-master:7077 \
# --deploy-mode client \
# --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
# --conf spark.sql.catalog.fabagent=org.apache.iceberg.spark.SparkCatalog \
# --conf spark.sql.catalog.fabagent.type=jdbc \
# --conf spark.sql.catalog.fabagent.jdbc.schema-version=V1 \
# --conf spark.sql.catalog.fabagent.uri=jdbc:postgresql://analytics_postgres:5432/analytics \
# --conf spark.sql.catalog.fabagent.jdbc.user=dbt \
# --conf spark.sql.catalog.fabagent.jdbc.password=dbt \
# --conf spark.sql.catalog.fabagent.warehouse=s3://fabagent/warehouse \
# --conf spark.sql.catalog.fabagent.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
# --conf spark.sql.catalog.fabagent.s3.endpoint=http://minio:9000 \
# --conf spark.sql.catalog.fabagent.s3.access-key-id=minio \
# --conf spark.sql.catalog.fabagent.s3.secret-access-key=minio123 \
# --conf spark.sql.catalog.fabagent.s3.path-style-access=true \
# --conf spark.sql.catalog.fabagent.s3.region=us-east-1 \
# --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
# --conf spark.hadoop.fs.s3a.access.key=minio \
# --conf spark.hadoop.fs.s3a.secret.key=minio123 \
# --conf spark.hadoop.fs.s3a.path.style.access=true \
# --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
# --conf spark.sql.catalog.fabagent.s3.region=us-east-1 \
# --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
# --conf spark.driver.extraJavaOptions=-Daws.region=us-east-1 \
# --conf spark.executor.extraJavaOptions=-Daws.region=us-east-1 \
#   /opt/airflow/dags/day04_iceberg_test.py