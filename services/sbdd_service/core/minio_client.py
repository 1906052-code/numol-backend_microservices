# services/sbdd_service/core/minio_client.py

from minio import Minio
import os

# Internal (Docker network)
MINIO_ENDPOINT_INTERNAL = "minio:9000"

# External (your machine)
MINIO_ENDPOINT_EXTERNAL = "localhost:9000"

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "pdb-uploads")

# Internal client: backend connects to MinIO
minio_client_internal = Minio(
    MINIO_ENDPOINT_INTERNAL,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# External signer client: DOES NOT connect, only signs URLs
minio_client_external_signer = Minio(
    MINIO_ENDPOINT_EXTERNAL,    # <-- This is the PUBLIC hostname
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# Ensure bucket exists (internal client)
if not minio_client_internal.bucket_exists(MINIO_BUCKET):
    minio_client_internal.make_bucket(MINIO_BUCKET)
