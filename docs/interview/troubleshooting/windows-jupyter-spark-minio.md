# FabAgent Troubleshooting: Windows Jupyter + Docker Spark + MinIO

**Status:** Resolved\
**Date:** 2026-11-24\
**Environment:** Windows Jupyter Driver, Docker Spark Standalone
cluster, MinIO object storage

## 1. Objective

Connect a Windows-based Jupyter Notebook to a Spark 4.0.1 Standalone
cluster running in Docker, then read a Parquet object stored in MinIO
through Hadoop S3A.

Target object:

``` text
s3a://fabagent/bronze/lots/ingestion_date=2026-10-27/lots.parquet
```

The final validation read **60 rows** successfully.

## 2. Architecture

``` text
Windows Host
└── VS Code / Jupyter Notebook
    ├── Python 3.10.11
    ├── Java 17
    └── PySpark 4.0.1 (Driver)
            |
            | spark://localhost:7077
            | Driver host: 192.168.0.192
            | Driver port: 39000
            | BlockManager port: 39001
            v
Docker Compose network: fabagent_airflow-spark-net
├── Spark Master   172.18.0.3
├── Spark Worker   172.18.0.8
├── MinIO          172.18.0.4
└── PostgreSQL     172.18.0.2

Spark Executor -- S3A/HTTP --> MinIO:9000
```

The same hostname, `minio`, resolves differently in each environment:

  Environment      `minio` resolves to   Purpose
  ---------------- --------------------- ------------------------------------
  Windows host     `127.0.0.1`           Uses Docker's published MinIO port
  Docker network   `172.18.0.4`          Uses Docker internal DNS

## 3. Problems and solutions

### 3.1 Java version conflict on Windows

**Symptom**

Spark initialization was affected by conflicting Java installations.
Java 8 was taking precedence over Java 17 in the Windows environment.

**Investigation**

Checked the Java installation and Windows `PATH`.

**Solution**

Configured Java 17 explicitly:

``` text
C:\Program Files\Eclipse Adoptium\jdk-17.0.21.9-hotspot
```

Verified that the Jupyter environment used Java 17 with Spark 4.0.1.

**Result:** Resolved.

### 3.2 Windows Spark Driver could not communicate with the Docker cluster

**Objective**

The Windows Driver needed to connect to the Spark Master and be
reachable by the Docker Executor.

**Investigation**

Tested the Spark Master port from Windows PowerShell:

``` powershell
Test-NetConnection localhost -Port 7077
```

The test returned:

``` text
TcpTestSucceeded : True
```

**Solution**

Configured the Driver's advertised host, bind address, and ports:

``` python
.config("spark.driver.host", "192.168.0.192")
.config("spark.driver.bindAddress", "0.0.0.0")
.config("spark.driver.port", "39000")
.config("spark.blockManager.port", "39001")
```

**Result:** The Windows Driver connected to the Spark Standalone
cluster, and the Docker Worker registered and launched executors.

### 3.3 Windows could not resolve the Docker service hostname `minio`

**Symptom**

The initial S3A attempt failed with:

``` text
java.net.UnknownHostException: minio
```

**Root cause**

The Windows host and Docker containers use different DNS environments.
Docker's internal service name `minio` was resolvable inside the Docker
network, but not initially on Windows.

**Investigation**

From the Docker Worker:

``` bash
docker exec spark-worker \
  curl http://minio:9000/minio/health/live
```

The request succeeded with HTTP 200.

**Solution**

Edited the Windows hosts file as Administrator:

``` text
C:\Windows\System32\drivers\etc\hosts
```

Added:

``` text
127.0.0.1 minio
```

Flushed the Windows DNS cache:

``` powershell
ipconfig /flushdns
```

Verified name resolution:

``` powershell
ping minio
```

Windows resolved `minio` to `127.0.0.1`.

**Important networking design**

Keep the same S3A endpoint in Spark:

``` text
http://minio:9000
```

The hostname resolves to loopback on Windows and to the MinIO container
IP inside Docker. This is a split-horizon DNS arrangement.

**Result:** Resolved.

### 3.4 Hadoop S3A dependencies were required

**Objective**

Spark needed the Hadoop S3A filesystem implementation and its AWS SDK
dependencies to access MinIO using `s3a://`.

**Solution**

Added these JARs to the Windows Jupyter Spark driver:

``` text
C:\FabAgent-Jupyter\jars\
    hadoop-aws-3.4.1.jar
    bundle-2.24.6.jar
```

The environment used Hadoop AWS 3.4.1 and AWS SDK bundle 2.24.6. The S3A
filesystem class and AWS SDK v2 classes were verified as available.

**Result:** The required classes were available to the Driver. The
successful end-to-end read later confirmed the configured setup worked
for this test.

### 3.5 MinIO Client installation attempts failed

**Objective**

Use MinIO Client (`mc`) to verify the bucket, object, and credentials
independently of Spark.

**Attempts and outcomes**

  ------------------------------------------------------------------------------------------
  Attempt                                                Outcome
  ------------------------------------------------------ -----------------------------------
  Docker image `minio/mc:latest`                         Image could not be pulled;
                                                         repository was unavailable

  `https://dl.min.io/client/mc/release/linux-amd64/mc`   HTTP 410 Gone

  GitHub release URL with an incorrect asset filename    HTTP 404 Not Found
  ------------------------------------------------------------------------------------------

**Working solution**

Downloaded the Linux AMD64 release binary from GitHub using the correct
asset filename:

``` bash
mkdir -p ~/bin
cd ~/bin

wget -O mc \
  https://github.com/minio/mc/releases/download/RELEASE.2025-08-13T08-35-41Z/mc.linux-amd64.RELEASE.2025-08-13T08-35-41Z

chmod +x mc
```

Checked the installation:

``` bash
~/bin/mc --version
```

Configured an alias. Enter credentials interactively rather than placing
secrets in shell history:

``` bash
read -rp "MinIO Access Key: " MINIO_ACCESS_KEY
read -rsp "MinIO Secret Key: " MINIO_SECRET_KEY
echo

~/bin/mc alias set local \
  http://localhost:9000 \
  "$MINIO_ACCESS_KEY" \
  "$MINIO_SECRET_KEY"

unset MINIO_ACCESS_KEY MINIO_SECRET_KEY
```

**Result:** MinIO Client was installed and could connect to MinIO.

### 3.6 Spark S3A initially returned HTTP 403 Forbidden

**Symptom**

The Spark read failed during Parquet schema inference. The Executor-side
error included:

``` text
java.nio.file.AccessDeniedException:
s3a://fabagent/bronze/lots/ingestion_date=2026-10-27/lots.parquet

S3Exception: Forbidden
Status Code: 403
```

A 403 indicates that the request was denied, but does not by itself
identify the precise cause.

**Investigation A --- Verify bucket access**

``` bash
~/bin/mc ls local/
```

The `fabagent/` bucket was listed.

**Investigation B --- Verify the target object**

``` bash
~/bin/mc ls \
  local/fabagent/bronze/lots/ingestion_date=2026-10-27/
```

**Investigation C --- Download the object**

``` bash
mkdir -p /tmp/fabagent-test

~/bin/mc cp \
  local/fabagent/bronze/lots/ingestion_date=2026-10-27/lots.parquet \
  /tmp/fabagent-test/lots.parquet

ls -lh /tmp/fabagent-test/lots.parquet
```

The object downloaded successfully and had a size of approximately 4.7
KiB (4,779 bytes).

This confirmed that the credentials used by `mc` could download the
target object.

**Investigation D --- Test S3A directly from the Windows Driver**

Used Hadoop's `FileSystem.newInstance` to bypass a potentially cached
filesystem instance and test the same object:

``` python
sc = spark.sparkContext
jvm = sc._jvm
conf = sc._jsc.hadoopConfiguration()

SOURCE_PATH = (
    "s3a://fabagent/bronze/lots/"
    "ingestion_date=2026-10-27/lots.parquet"
)

path = jvm.org.apache.hadoop.fs.Path(SOURCE_PATH)

fs = jvm.org.apache.hadoop.fs.FileSystem.newInstance(
    path.toUri(), conf
)

try:
    print("Checking metadata...")
    status = fs.getFileStatus(path)
    print("Metadata OK")
    print("File size:", status.getLen(), "bytes")

    print("Testing object read...")
    stream = fs.open(path)
    try:
        print("First byte:", stream.read())
    finally:
        stream.close()
finally:
    fs.close()
```

Output:

``` text
Metadata OK
File size: 4779 bytes
First byte: 80
```

The first byte value `80` is ASCII `P`, the first character of the
Parquet magic header `PAR1`.

The Windows Driver could therefore access the object through S3A.

**Investigation E --- Confirm credentials**

Confirmed that the credentials configured in Jupyter matched those used
by MinIO Client. No secret values need to be included in project
documentation or shared logs.

**Investigation F --- Apply and verify S3A configuration**

The working Hadoop configuration was:

``` python
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set(
    "fs.s3a.endpoint",
    "http://minio:9000"
)

hadoop_conf.set(
    "fs.s3a.path.style.access",
    "true"
)

hadoop_conf.set(
    "fs.s3a.connection.ssl.enabled",
    "false"
)

hadoop_conf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)

hadoop_conf.set("fs.s3a.access.key", "YOUR_ACCESS_KEY")
hadoop_conf.set("fs.s3a.secret.key", "YOUR_SECRET_KEY")
```

The endpoint and credential-provider settings were checked in the active
Spark Hadoop configuration.

**Important diagnostic correction**

Do not access `spark.sparkContext` inside a function executed by
`mapPartitions` or another Executor-side transformation. `SparkContext`
is a Driver-side object and cannot be used from worker code.

For example, this is invalid as an Executor diagnostic:

``` python
def executor_s3a_test(_):
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    ...
```

Instead, use a real Spark read/action to validate distributed access,
and inspect Executor logs if it fails.

**Outcome**

After applying the working configuration, the distributed Spark read
succeeded. The exact original cause of the earlier 403 was not isolated
to one definitive setting; the final working configuration and
successful read are established, but the historical root cause should
not be overstated.

## 4. Final working S3A configuration

The following is the configuration validated in the successful notebook
test. Supply credentials securely at runtime rather than committing them
to source control.

``` python
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")

hadoop_conf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)

hadoop_conf.set("fs.s3a.access.key", ACCESS_KEY)
hadoop_conf.set("fs.s3a.secret.key", SECRET_KEY)
```

## 5. Final end-to-end validation

Executed in Windows Jupyter:

``` python
SOURCE_PATH = (
    "s3a://fabagent/bronze/lots/"
    "ingestion_date=2026-10-27/lots.parquet"
)

df = spark.read.parquet(SOURCE_PATH)

df.printSchema()
df.show(5)

print("Total rows:", df.count())
```

Successful output:

``` text
Spark: 4.0.1

root
 |-- lot_id: string
 |-- product_id: string
 |-- lot_type: string
 |-- priority: long
 |-- wafer_count: long
 |-- lot_start_date: string

Total rows: 60
```

The first five rows were displayed successfully, and the count returned
60.

### Validation checklist

-   [x] Windows Jupyter uses Java 17.
-   [x] Windows Spark Driver connects to Spark Master.
-   [x] Spark Worker registers and launches an Executor.
-   [x] Windows resolves `minio` to `127.0.0.1`.
-   [x] Docker resolves `minio` through internal Docker DNS.
-   [x] Hadoop S3A dependencies are available to the Driver.
-   [x] MinIO Client can list the bucket.
-   [x] MinIO Client can download the target Parquet object.
-   [x] Windows Driver can read the object through S3A.
-   [x] Spark distributed read and count return 60 rows.

## 6. Key engineering lessons

  -----------------------------------------------------------------------
  Topic                               Lesson
  ----------------------------------- -----------------------------------
  Driver vs Executor                  They run in different environments
                                      and can have different network
                                      paths and runtime configuration.

  Docker DNS                          Docker service names are resolved
                                      inside the Docker network; Windows
                                      needs its own hostname resolution.

  Split-horizon DNS                   The same hostname can resolve to
                                      different addresses in different
                                      environments.

  Hadoop S3A                          Spark accesses S3-compatible object
                                      storage through Hadoop's S3A
                                      filesystem.

  Dependency compatibility            Hadoop AWS and AWS SDK dependencies
                                      must be compatible with the
                                      Hadoop/Spark runtime.

  Authentication vs authorization     A successful connection or bucket
                                      listing does not automatically
                                      prove access to every object.

  Distributed debugging               A Driver-side read test does not
                                      replace a real Executor-side Spark
                                      action.

  Error diagnosis                     HTTP 403 is an access-denied
                                      result, not a complete root-cause
                                      diagnosis.

  Spark execution model               Do not call `SparkContext` from
                                      Executor-side transformations.
  -----------------------------------------------------------------------

## 7. Suggested project documentation layout

``` text
FabAgent/
├── config/
│   └── spark_config.py
├── docs/
│   ├── day04-iceberg.md
│   └── troubleshooting/
│       └── windows-jupyter-spark-minio.md
└── notebooks/
    └── spark_minio_validation.ipynb
```

Suggested commit:

``` bash
git add docs/troubleshooting/windows-jupyter-spark-minio.md
git commit -m "docs: document Windows Jupyter Spark MinIO integration"
```

## 8. Recommended next steps

1.  Move Spark and S3A initialization into a reusable configuration
    module.
2.  Load MinIO credentials from environment variables or a secrets
    manager; do not commit credentials.
3.  Build the Bronze-to-Silver transformation with PySpark.
4.  Write validated Silver data into the existing Iceberg catalog.
5.  Orchestrate the pipeline with Airflow.

**Milestone achieved:** Windows Jupyter successfully controls a Docker
Spark 4.0.1 cluster and reads MinIO Parquet data through S3A, with 60
records validated end to end.
