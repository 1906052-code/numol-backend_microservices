# numol-microservices


docker compose up --build -d

http://localhost:8089/  --- locust


        ============================= curls ===========================


Register

curl --location 'http://127.0.0.1:8001/user/register' \
--header 'Content-Type: application/json' \
--data-raw '{"name":"akankshu","email":"akankshu@gmail.com", "password":"akankshu1112"}'



Login

curl --location 'http://localhost:8001/user/login' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "grewal@example.com",
  "password": "mySecurePassword123"
}'


Otp request

curl --location 'http://localhost:8001/user/request-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "akankshu@gmail.com"
}'

8003
Verify OTP

curl --location 'http://localhost:8001/user/verify-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "akankshu@gmail.com",
  "otp": "773375" 
}'


Create-project

curl --location 'http://127.0.0.1:8002/project/create-project?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
    "name": "testin 1.3",
    "description": "testing 1.3"
}'


Create-experiments

curl --location 'http://127.0.0.1:8002/experiment/92db94be-9ec2-4544-ad1c-ae30d872fd07/create-experiments?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
    "name": "Experiment_Alpha 1.11",
    "description": "second test run for the project."
}'



upload-PDB and the saikat’s prediction API requests

curl --location 'http://localhost:8003/sbdd/2a677494-635a-494e-a063-e64f298a87df/sbdd/upload-pdb' \
--header 'accept: application/json' \
--form 'pdb_file=@"/home/akankshunagi/Downloads/parp1.pdb"'









services/sbdd_generation_service/core/sbdd_generate_molecules.py



"""
sbdd_generate_molecules.py

This file handles:
1. Molecule generation trigger (after Kafka event)
2. Fetching pocket params from Cassandra
3. Downloading protein file from MinIO using RAW HTTP
4. Preparing for actual model inference (currently simulated)
"""

import time
import random
import json
import asyncio
from uuid import UUID

# Cassandra connector
from common.db.cassandra_connector import get_cassandra_session

# RAW MinIO HTTP download function (no SDK)
from services.sbdd_generation_service.core.minio_raw import minio_download


# Open Cassandra session once
session = get_cassandra_session()


async def fetch_protein_pdb(minio_key: str) -> bytes:
    """
    Wrapper that calls the raw HTTP MinIO downloader.
    We keep this async because httpx is async-based.
    """
    print(f"[GEN] Fetching protein from MinIO key: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded PDB size: {len(pdb_bytes)} bytes")
    return pdb_bytes


def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    """
    Main pipeline for molecule generation.

    Triggered by Kafka event:
    "sbdd.final.checkpoint"

    Steps:
    1. Parse final checkpoint
    2. Load SBDD pocket parameters from Cassandra
    3. Download uploaded protein file from MinIO
    4. Run molecule generation logic
    """

    print(f"[GENERATION] Starting molecule generation for Job: {job_id}")
    print(f"[GENERATION] Experiment: {experiment_id}")

    # Show full state for debugging
    print("\nRAW final_state:")
    print(json.dumps(final_state, indent=2))

    # Extract checkpoint path
    paths = final_state.get("path", [])
    if paths:
        first_path = paths[0]
        print(f"\nFIRST CHECKPOINT PATH: {first_path}")
    else:
        print("[WARN] No checkpoint paths in final_state")

    # Validate sbdd_id
    sbdd_id = final_state.get("sbdd_id")
    try:
        valid_sbdd_uuid = UUID(sbdd_id)
    except Exception:
        print(f"[ERROR] Invalid sbdd_id: {sbdd_id}")
        return

    # Pull SBDD pocket data from Cassandra
    query = """
        SELECT x, y, z, width, height, depth 
        FROM sbdd_pocket_prediction 
        WHERE sbdd_id = %s ALLOW FILTERING
    """

    try:
        row = session.execute(query, (valid_sbdd_uuid,)).one()
        if row:
            print("\n[DB] SBDD Pocket Prediction:")
            print(f"   Center   = ({row.x}, {row.y}, {row.z})")
            print(f"   Box dims = ({row.width}, {row.height}, {row.depth})")
        else:
            print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
    except Exception as e:
        print(f"[DB ERROR] {e}")
        return

    # ----------------------------------------------------------------------
    # 4. Download protein file from MinIO
    # ----------------------------------------------------------------------
    minio_key = final_state.get("uploaded_file_key")

    if minio_key:
        print(f"[GEN] Starting MinIO download for key: {minio_key}")
        try:
            pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))
            print(f"[GEN] MinIO download OK, bytes={len(pdb_bytes)}")
        except Exception as e:
            print(f"[GEN] MinIO download FAILED: {e}")
            return
    else:
        print("[GEN] No uploaded_file_key found in final_state")
        return

    # ----------------------------------------------------------------------
    # 5. Simulate molecule generation
    # ----------------------------------------------------------------------
    print("[GEN] Running molecule generation simulation...")
    time.sleep(1)

    simulated_count = random.randint(5, 20)
    print(f"[GEN] Successfully generated {simulated_count} molecules (SIMULATED)")
