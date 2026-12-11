import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError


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
# Upload
# --------------------------------------------------

def upload_parquet_files(s3):
    files = list(PARQUET_DIR.glob("*.parquet"))

    if not files:
        raise FileNotFoundError(
            f"No Parquet files found in {PARQUET_DIR}"
        )

    for file_path in files:
        object_key = f"raw/{file_path.name}"

        print(f"Uploading {file_path} → s3://{BUCKET_NAME}/{object_key}")

        s3.upload_file(
            str(file_path),
            BUCKET_NAME,
            object_key,
        )

    print(f"Uploaded {len(files)} files successfully.")


def main():
    s3 = get_s3_client()

    ensure_bucket_exists(s3)
    upload_parquet_files(s3)


if __name__ == "__main__":
    main()