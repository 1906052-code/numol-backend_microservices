from minio import Minio
from typing import Optional
import os
from minio.error import S3Error

# Hardcoded defaults for Docker Compose MinIO (no env vars needed)
endpoint = "minio:9000"  # Use service name 'minio' as hostname
access_key = "minioadmin"
secret_key = "minioadmin"

minio_client_internal = Minio(
    endpoint=endpoint,
    access_key=access_key,
    secret_key=secret_key,
    secure=False,  # HTTP for local MinIO
)

# New bucket name - using a descriptive one for your SBDD service
MINIO_BUCKET = "sbdd-storage-bucket"  # Change if you prefer (lowercase, no spaces)

# Create the bucket if it doesn't exist (runs on module import/startup)
try:
    minio_client_internal.make_bucket(
        bucket_name=MINIO_BUCKET,  # Keyword-only required
        location="us-east-1"       # Keyword; adjust if needed
    )
    print(f"New bucket '{MINIO_BUCKET}' created successfully.")
except S3Error as err:
    if err.code == "BucketAlreadyOwnedByYou" or err.code == "BucketAlreadyExists":
        print(f"Bucket '{MINIO_BUCKET}' already exists.")
    else:
        print(f"Error creating bucket: {err}")
        raise err