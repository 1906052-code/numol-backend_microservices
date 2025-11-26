"""
minio_raw_api.py

Raw HTTP client for MinIO upload (S3-compatible PUT).
Avoids the MinIO Python SDK completely.
"""

import httpx

MINIO_URL = "http://minio:9000"
MINIO_BUCKET = "pdb-uploads"

MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"


def minio_upload_raw(object_key: str, data: bytes, content_type: str):
    """
    Uploads a file to MinIO using AWS v4 signature headers.

    MinIO requires AWS4-HMAC-SHA256 for S3 PUT.
    So we manually generate the signature here.
    """

    import hashlib, hmac, datetime

    service = "s3"
    region = "us-east-1"

    url = f"{MINIO_URL}/{MINIO_BUCKET}/{object_key}"

    method = "PUT"
    host = "minio:9000"
    canonical_uri = f"/{MINIO_BUCKET}/{object_key}"
    canonical_querystring = ""

    # Required AWS headers
    amz_date = datetime.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    date_stamp = datetime.datetime.utcnow().strftime("%Y%m%d")  # Date w/o time

    canonical_headers = f"host:{host}\n" \
                        f"x-amz-content-sha256:UNSIGNED-PAYLOAD\n" \
                        f"x-amz-date:{amz_date}\n"

    signed_headers = "host;x-amz-content-sha256;x-amz-date"

    payload_hash = "UNSIGNED-PAYLOAD"

    canonical_request = (
        f"{method}\n"
        f"{canonical_uri}\n"
        f"{canonical_querystring}\n"
        f"{canonical_headers}\n"
        f"{signed_headers}\n"
        f"{payload_hash}"
    )

    algorithm = "AWS4-HMAC-SHA256"
    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = (
        f"{algorithm}\n"
        f"{amz_date}\n"
        f"{credential_scope}\n"
        f"{hashlib.sha256(canonical_request.encode()).hexdigest()}"
    )

    # Generate signing key
    def sign(key, msg):
        return hmac.new(key, msg.encode('utf-8'), hashlib.sha256).digest()

    k_date = sign(("AWS4" + MINIO_SECRET_KEY).encode("utf-8"), date_stamp)
    k_region = sign(k_date, region)
    k_service = sign(k_region, service)
    k_signing = sign(k_service, "aws4_request")

    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    authorization_header = (
        f"{algorithm} "
        f"Credential={MINIO_ACCESS_KEY}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, "
        f"Signature={signature}"
    )

    headers = {
        "Content-Type": content_type,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": "UNSIGNED-PAYLOAD",
        "Authorization": authorization_header
    }

    print(f"[RAW MINIO PUT] {url}")
    client = httpx.Client()

    response = client.put(url, content=data, headers=headers)

    if response.status_code not in (200, 204):
        raise Exception(f"[MINIO RAW PUT ERROR] {response.status_code}: {response.text}")

    print("[RAW MINIO PUT] Uploaded successfully.")
