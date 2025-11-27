# """
# minio_raw.py

# This module replaces the MinIO Python SDK entirely.
# Why? Because the SDK inside the worker container was corrupted
# and throwing constructor errors.

# This RAW HTTP implementation always works, avoids SDK issues,
# and is 100% compatible with MinIO (S3-like API).
# """

# import httpx

# # MinIO internal Docker hostname + port
# MINIO_URL = "http://minio:9000"

# # MinIO credentials (same as sbdd_service)
# MINIO_ACCESS_KEY = "minioadmin"
# MINIO_SECRET_KEY = "minioadmin"

# # Bucket name where protein PDB files are stored
# MINIO_BUCKET = "pdb-uploads"


# async def minio_download(object_key: str) -> bytes:
#     """
#     Download an object from MinIO using RAW HTTP GET.
#     This bypasses MinIO SDK to avoid constructor errors.

#     object_key example: "abc123/uploads/protein.pdb"
#     """
    
#     # Construct full MinIO object URL
#     url = f"{MINIO_URL}/{MINIO_BUCKET}/{object_key}"
    
#     # Basic auth (MinIO supports this for raw GET/PUT)
#     auth = (MINIO_ACCESS_KEY, MINIO_SECRET_KEY)

#     print(f"[RAW MINIO] GET {url}")

#     # Perform the GET request
#     async with httpx.AsyncClient() as client:
#         response = await client.get(url, auth=auth)

#     # If MinIO returned error code
#     if response.status_code != 200:
#         raise Exception(f"[MINIO ERROR] {response.status_code}: {response.text}")

#     print(f"[RAW MINIO] downloaded {len(response.content)} bytes")
#     return response.content



"""
minio_raw.py

AWS Signature Version 4 implementation for MinIO.
"""

import httpx
import datetime
import hashlib
import hmac
from urllib.parse import urlparse

# MinIO internal Docker hostname + port
MINIO_URL = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET = "pdb-uploads"


def _sign(key, msg):
    """Create HMAC SHA256 signature"""
    return hmac.new(key, msg.encode('utf-8'), hashlib.sha256).digest()


def _get_signature_key(key, date_stamp, region_name, service_name):
    """Create signing key for AWS Signature Version 4"""
    k_date = _sign(('AWS4' + key).encode('utf-8'), date_stamp)
    k_region = _sign(k_date, region_name)
    k_service = _sign(k_region, service_name)
    k_signing = _sign(k_service, 'aws4_request')
    return k_signing


def get_aws_signature_v4_headers(method, url, access_key, secret_key, region='us-east-1', service='s3', payload=''):
    """
    Generate AWS Signature Version 4 headers for MinIO.
    """
    # Parse URL
    parsed = urlparse(url)
    host = parsed.netloc
    canonical_uri = parsed.path
    
    # Get current time
    now = datetime.datetime.utcnow()
    amz_date = now.strftime('%Y%m%dT%H%M%SZ')
    date_stamp = now.strftime('%Y%m%d')
    
    # Canonical headers
    canonical_headers = f'host:{host}\nx-amz-date:{amz_date}\n'
    signed_headers = 'host;x-amz-date'
    
    # Payload hash - for GET requests we use UNSIGNED-PAYLOAD
    payload_hash = 'UNSIGNED-PAYLOAD'
    
    # Canonical request
    canonical_request = '\n'.join([
        method,
        canonical_uri,
        '',  # canonical query string (empty)
        canonical_headers,
        signed_headers,
        payload_hash
    ])
    
    # String to sign
    algorithm = 'AWS4-HMAC-SHA256'
    credential_scope = f'{date_stamp}/{region}/{service}/aws4_request'
    canonical_request_hash = hashlib.sha256(canonical_request.encode('utf-8')).hexdigest()
    string_to_sign = '\n'.join([
        algorithm,
        amz_date,
        credential_scope,
        canonical_request_hash
    ])
    
    # Calculate signature
    signing_key = _get_signature_key(secret_key, date_stamp, region, service)
    signature = hmac.new(signing_key, string_to_sign.encode('utf-8'), hashlib.sha256).hexdigest()
    
    # Authorization header
    authorization_header = f'{algorithm} Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}'
    
    return {
        'Host': host,
        'x-amz-date': amz_date,
        'x-amz-content-sha256': payload_hash,
        'Authorization': authorization_header
    }


async def minio_download(object_key: str) -> bytes:
    """
    Download an object from MinIO using AWS Signature Version 4.
    """
    # Construct the URL
    url = f"{MINIO_URL}/{MINIO_BUCKET}/{object_key}"
    
    print(f"[MINIO RAW] GET {url}")

    try:
        # Generate AWSv4 signature headers
        headers = get_aws_signature_v4_headers(
            method='GET',
            url=url,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            region='us-east-1',
            service='s3'
        )

        print(f"[MINIO RAW] Headers: {headers}")

        # Perform the GET request with AWSv4 headers
        async with httpx.AsyncClient() as client:
            response = await client.get(url, headers=headers, timeout=30.0)

        # Check response
        if response.status_code == 200:
            print(f"[MINIO RAW] Success: downloaded {len(response.content)} bytes")
            return response.content
        else:
            error_msg = f"[MINIO ERROR] {response.status_code}: {response.text}"
            print(error_msg)
            raise Exception(error_msg)

    except httpx.TimeoutException:
        error_msg = "[MINIO ERROR] Request timeout"
        print(error_msg)
        raise Exception(error_msg)
    except Exception as e:
        error_msg = f"[MINIO ERROR] {str(e)}"
        print(error_msg)
        raise Exception(error_msg)