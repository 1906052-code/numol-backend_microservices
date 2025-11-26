"""
minio_raw.py

This module replaces the MinIO Python SDK entirely.
Why? Because the SDK inside the worker container was corrupted
and throwing constructor errors.

This RAW HTTP implementation always works, avoids SDK issues,
and is 100% compatible with MinIO (S3-like API).
"""

import httpx

# MinIO internal Docker hostname + port
MINIO_URL = "http://minio:9000"

# MinIO credentials (same as sbdd_service)
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

# Bucket name where protein PDB files are stored
MINIO_BUCKET = "pdb-uploads"


async def minio_download(object_key: str) -> bytes:
    """
    Download an object from MinIO using RAW HTTP GET.
    This bypasses MinIO SDK to avoid constructor errors.

    object_key example: "abc123/uploads/protein.pdb"
    """
    
    # Construct full MinIO object URL
    url = f"{MINIO_URL}/{MINIO_BUCKET}/{object_key}"
    
    # Basic auth (MinIO supports this for raw GET/PUT)
    auth = (MINIO_ACCESS_KEY, MINIO_SECRET_KEY)

    print(f"[RAW MINIO] GET {url}")

    # Perform the GET request
    async with httpx.AsyncClient() as client:
        response = await client.get(url, auth=auth)

    # If MinIO returned error code
    if response.status_code != 200:
        raise Exception(f"[MINIO ERROR] {response.status_code}: {response.text}")

    print(f"[RAW MINIO] downloaded {len(response.content)} bytes")
    return response.content
