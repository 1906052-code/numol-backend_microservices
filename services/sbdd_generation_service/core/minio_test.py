from minio import Minio

print("Loading isolated MinIO client...")

client = Minio(
    "minio:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

print("Isolated MinIO client created:", client)
