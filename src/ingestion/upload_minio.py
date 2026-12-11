import hashlib
import pandas as pd
import os
from pathlib import Path
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError
from uuid import uuid4
from src.ingestion.quality_gate import run_quality_gate

MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "http://localhost:9000",
)

MINIO_ACCESS_KEY = os.getenv(
    "MINIO_ACCESS_KEY",
    "minio",
)

MINIO_SECRET_KEY = os.getenv(
    "MINIO_SECRET_KEY",
    "minio123",
)

BUCKET_NAME = "fabagent"
PARQUET_DIR = Path("data/parquet")
PROJECT_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = (
    PROJECT_ROOT / "data" / "manifests" / "ingestion_manifest.parquet"
)
# --------------------------------------------------
# S3 Client
# --------------------------------------------------

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )

# --------------------------------------------------
# Checksum Calculation
# --------------------------------------------------

def calculate_sha256(file_path, chunk_size=1024 * 1024):
    """
    Calculate SHA-256 checksum without loading
    the entire file into memory.
    """

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as f:

        while chunk := f.read(chunk_size):
            sha256.update(chunk)

    return sha256.hexdigest()

# --------------------------------------------------
# Bucket
# --------------------------------------------------

def ensure_bucket_exists(s3):
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
        print(f"Bucket already exists: {BUCKET_NAME}")

    except ClientError as e:
        error_code = e.response["Error"].get("Code")
        if error_code in ("404", "NoSuchBucket", "NotFound"):
            print(f"Creating bucket: {BUCKET_NAME}")
            s3.create_bucket(Bucket=BUCKET_NAME)
        else:
            raise

# --------------------------------------------------
# Check if object exists
# --------------------------------------------------

def get_existing_object(s3, object_key):

    try:

        response = s3.head_object(
            Bucket=BUCKET_NAME,
            Key=object_key
        )

        return response

    except ClientError as e:

        error_code = e.response["Error"].get("Code")

        if error_code in ("404", "NoSuchKey", "NotFound"):

            return None

        raise

# --------------------------------------------------
# Upload
# --------------------------------------------------

def upload_parquet_files(s3):
    parquet_files = list(PARQUET_DIR.glob("*.parquet"))

    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files found in {PARQUET_DIR}"
        )
    
    run_time = datetime.now(timezone.utc)

    ingestion_date = run_time.strftime("%Y-%m-%d")
    run_id = run_time.strftime("%Y%m%dT%H%M%SZ")

    print(f"Ingestion date: {ingestion_date}")
    print(f"Run ID: {run_id}")

    uploaded = 0
    skipped = 0
    updated = 0
    manifest_records = []
    status = ""

    for file_path in parquet_files:
        dataset_name = file_path.stem

        object_key = (
            f"bronze/"
            f"{dataset_name}/"
            f"ingestion_date={ingestion_date}/"
            f"{file_path.name}"
        )

        local_sha256 = calculate_sha256(file_path)

        print(f"Local SHA-256: {local_sha256}")

        existing = get_existing_object(
            s3,
            object_key
        )

        if existing:
            existing_metadata = (
                existing.get("Metadata", {}))
            existing_sha256 = (
                existing_metadata.get("sha256"))

            print(f"Existing SHA-256:\n {existing_sha256}")
            if existing_sha256 == local_sha256:
                print("✓ Same data already exists.\nSkipping upload." )
                skipped += 1
                status = "skipped"
                continue

            print("⚠ Existing object has different checksum.")
            print("Uploading updated data.")
            updated += 1
            status = "updated"
        metadata = {
            "source": "fabagent_generator",
            "dataset": dataset_name,
            "ingestion-date": ingestion_date,
            "run-id": run_id,
            "sha256": local_sha256,
        }

        print(f"Uploading {file_path} \n → s3://{BUCKET_NAME}/{object_key}\n")

        s3.upload_file(
            str(file_path),
            BUCKET_NAME,
            object_key,
            ExtraArgs={"Metadata": metadata}
        )
        uploaded += 1
        status = "uploaded"
        manifest_records.append(
            create_manifest_record(
                file_path=file_path,
                object_key=object_key,
                sha256=local_sha256,
                ingestion_date=ingestion_date,
                run_id=run_id,
                status=status,
            )
        )
    print("\n" + "=" * 50)
    print(f"Uploaded : {uploaded}")
    print(f"Skipped  : {skipped}")
    print(f"Updated  : {updated}")
    print(f"Total    : {len(parquet_files)}")
    return manifest_records

# --------------------------------------------------
# manifest record creation
# --------------------------------------------------   

def create_manifest_record(
    file_path,
    object_key,
    sha256,
    ingestion_date,
    run_id,
    status,
):
    return {
        "dataset": file_path.stem,
        "source_file": file_path.name,
        "object_key": object_key,
        "row_count": len(pd.read_parquet(file_path)),
        "file_size_bytes": file_path.stat().st_size,
        "sha256": sha256,
        "ingestion_date": ingestion_date,
        "ingestion_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "run_id": run_id,
        "status": status,
    }

# --------------------------------------------------
# manifest record writing
# --------------------------------------------------   

def write_manifest(manifest_records):

    manifest_dir = (
        PROJECT_ROOT / "data" / "manifests"
    )

    manifest_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    manifest_path = (manifest_dir/"ingestion_manifest.parquet" )
    new_manifest = pd.DataFrame(manifest_records )

    if manifest_path.exists():
        existing_manifest = pd.read_parquet(manifest_path)

        manifest = pd.concat([existing_manifest,new_manifest],ignore_index=True)

    else:
        manifest = new_manifest

    manifest.to_parquet(
        manifest_path,
        index=False
        )

    print(f"\nManifest written to:"f"\n{manifest_path}")

    print(f"Manifest records: {len(new_manifest)}")

# --------------------------------------------------
# manifest record appending
# --------------------------------------------------   

def append_manifest_records(records: list[dict]) -> None:
    """Append manifest records without discarding previous runs."""

    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)

    new_records = pd.DataFrame(records)

    if MANIFEST_PATH.exists():
        existing = pd.read_parquet(MANIFEST_PATH)

        # Preserve old columns while allowing the manifest schema to evolve.
        combined = pd.concat(
            [existing, new_records],
            ignore_index=True,
            sort=False,
        )
    else:
        combined = new_records

    combined.to_parquet(MANIFEST_PATH, index=False)

# --------------------------------------------------
# blocked run recording
# --------------------------------------------------   

def record_blocked_run(
    quality_report: pd.DataFrame,
    run_id: str,
    ingestion_timestamp: str,
) -> None:
    """Record validation results when ingestion is blocked."""

    records = []

    for _, row in quality_report.iterrows():
        validation_status = str(row["status"]).upper()

        error_message = str(row.get("errors", ""))
        if error_message.lower() == "nan":
            error_message = ""

        records.append({
            "dataset": row["dataset"],
            "source_file": None,
            "object_key": None,
            "row_count": row.get("row_count"),
            "file_size_bytes": None,
            "sha256": None,
            "ingestion_date": ingestion_timestamp[:10],
            "ingestion_timestamp": ingestion_timestamp,
            "run_id": run_id,
            "status": "BLOCKED",
            "validation_status": validation_status,
            "ingestion_status": "BLOCKED_VALIDATION_FAILED",
            "error_message": error_message,
        })

    append_manifest_records(records)
    print(f"Blocked run recorded in {MANIFEST_PATH}")

def main():
    run_id = str(uuid4())
    ingestion_timestamp = datetime.now(timezone.utc).isoformat()

    quality_passed, quality_report = run_quality_gate()

    if not quality_passed:
        # Record the blocked run in the manifest.
        record_blocked_run(
            quality_report=quality_report,
            run_id=run_id,
            ingestion_timestamp=ingestion_timestamp,
        )
        raise SystemExit("Ingestion stopped: data quality checks failed.")

    s3 = get_s3_client()

    ensure_bucket_exists(s3)
    manifest_records = upload_parquet_files(s3)
    write_manifest(manifest_records)


if __name__ == "__main__":
    main()


