# services/sbdd_service/core/minio_client.py

from minio import Minio
from minio.error import S3Error
import os

# --- Configuration (Set these in environment variables or a config file) ---
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000") # Use service name 'minio' if running in Docker network
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "pdb-uploads")

def get_minio_client() -> Minio:
    """Initializes and returns the MinIO client."""
    try:
        # NOTE: Set secure=True if running MinIO with HTTPS/TLS
        client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            secure=False
        )
        # Ensure the bucket exists
        if not client.bucket_exists(MINIO_BUCKET):
            client.make_bucket(MINIO_BUCKET)
            print(f"MinIO bucket '{MINIO_BUCKET}' created.")
            
        return client

    except S3Error as e:
        print(f"MinIO initialization failed: {e}")
        # Depending on your environment, you may want to re-raise or handle this more gracefully
        raise ConnectionError("Failed to connect to MinIO storage.") from e
    
minio_client = get_minio_client()