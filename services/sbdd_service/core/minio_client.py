# services/sbdd_service/core/minio_client.py

from minio import Minio
import os

# MinIO hostname inside Docker network
MINIO_ENDPOINT_INTERNAL = "minio:9000"

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "pdb-uploads")

# Internal MinIO client (backend server -> MinIO)
minio_client_internal = Minio(
    MINIO_ENDPOINT_INTERNAL,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# Ensure bucket exists (safe & idempotent)
found = minio_client_internal.bucket_exists(MINIO_BUCKET)
if not found:
    minio_client_internal.make_bucket(MINIO_BUCKET)
    print(f"Created MinIO bucket: {MINIO_BUCKET}")
else:
    print(f"MinIO bucket '{MINIO_BUCKET}' exists.")
