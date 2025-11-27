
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


# def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
#     """
#     Main pipeline for molecule generation.

#     Triggered by Kafka event:
#     "sbdd.final.checkpoint"

#     Steps:
#     1. Parse final checkpoint
#     2. Load SBDD pocket parameters from Cassandra
#     3. Download uploaded protein file from MinIO
#     4. Run molecule generation logic
#     """

#     print(f"[GENERATION] Starting molecule generation for Job: {job_id}")
#     print(f"[GENERATION] Experiment: {experiment_id}")

#     # Show full state for debugging
#     print("\nRAW final_state:")
#     print(json.dumps(final_state, indent=2))

#     # Extract checkpoint path
#     paths = final_state.get("path", [])
#     if paths:
#         first_path = paths[0]
#         print(f"\nFIRST CHECKPOINT PATH: {first_path}")
#     else:
#         print("[WARN] No checkpoint paths in final_state")

#     # Validate sbdd_id
#     sbdd_id = final_state.get("sbdd_id")
#     try:
#         valid_sbdd_uuid = UUID(sbdd_id)
#     except Exception:
#         print(f"[ERROR] Invalid sbdd_id: {sbdd_id}")
#         return

#     # Pull SBDD pocket data from Cassandra
#     query = """
#         SELECT x, y, z, width, height, depth 
#         FROM sbdd_pocket_prediction 
#         WHERE sbdd_id = %s ALLOW FILTERING
#     """

#     try:
#         row = session.execute(query, (valid_sbdd_uuid,)).one()
#         if row:
#             print("\n[DB] SBDD Pocket Prediction:")
#             print(f"   Center   = ({row.x}, {row.y}, {row.z})")
#             print(f"   Box dims = ({row.width}, {row.height}, {row.depth})")
#         else:
#             print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
#     except Exception as e:
#         print(f"[DB ERROR] {e}")
#         return

#     # ----------------------------------------------------------------------
#     # 4. Download protein file from MinIO
#     # ----------------------------------------------------------------------
#     minio_key = final_state.get("uploaded_file_key")

#     if minio_key:
#         print(f"[GEN] Starting MinIO download for key: {minio_key}")
#         try:
#             pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))
#             print(f"[GEN] MinIO download OK, bytes={len(pdb_bytes)}")
#         except Exception as e:
#             print(f"[GEN] MinIO download FAILED: {e}")
#             return
#     else:
#         print("[GEN] No uploaded_file_key found in final_state")
#         return

#     # ----------------------------------------------------------------------
#     # 5. Simulate molecule generation
#     # ----------------------------------------------------------------------
#     print("[GEN] Running molecule generation simulation...")
#     time.sleep(1)

#     simulated_count = random.randint(5, 20)
#     print(f"[GEN] Successfully generated {simulated_count} molecules (SIMULATED)")



def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    """
    Main pipeline for molecule generation.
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

    # ----------------------------------------------------------------------
    # 2. Pull SBDD pocket data from Cassandra INCLUDING uploaded_file_key
    # ----------------------------------------------------------------------
    query = """
        SELECT x, y, z, width, height, depth, uploaded_file_key 
        FROM sbdd_pocket_prediction 
        WHERE sbdd_id = %s ALLOW FILTERING
    """

    try:
        row = session.execute(query, (valid_sbdd_uuid,)).one()
        if row:
            print("\n[DB] SBDD Pocket Prediction:")
            print(f"   Center   = ({row.x}, {row.y}, {row.z})")
            print(f"   Box dims = ({row.width}, {row.height}, {row.depth})")
            print(f"   File Key = {row.uploaded_file_key}")
            
            # ----------------------------------------------------------------------
            # 3. Download protein file from MinIO using the file key from Cassandra
            # ----------------------------------------------------------------------
            minio_key = row.uploaded_file_key
            
            if minio_key:
                print(f"[GEN] Starting MinIO download for key: {minio_key}")
                try:
                    pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))
                    print(f"[GEN] MinIO download OK, bytes={len(pdb_bytes)}")
                    # INSPECT THE FILE CONTENT
                    
                    print("\n" + "="*50)
                    print("PDB FILE CONTENT PREVIEW:")
                    print("="*50)

# Decode bytes to string and print first 20 lines
                    pdb_content = pdb_bytes.decode('utf-8')
                    lines = pdb_content.split('\n')[:20]  # First 20 lines

                    for i, line in enumerate(lines, 1):
                        print(f"{i:3d}: {line}")

                    print("..." if len(pdb_content.split('\n')) > 20 else "")
                    print("="*50)
                    
                    # ----------------------------------------------------------------------
                    # 4. Simulate molecule generation (your actual logic goes here)
                    # ----------------------------------------------------------------------
                    print("[GEN] Running molecule generation simulation...")
                    time.sleep(1)
                    
                    simulated_count = random.randint(5, 20)
                    print(f"[GEN] Successfully generated {simulated_count} molecules (SIMULATED)")
                    
                except Exception as e:
                    print(f"[GEN] MinIO download FAILED: {e}")
                    return
            else:
                print("[GEN] No uploaded_file_key found in Cassandra record")
                return
                
        else:
            print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
            return
            
    except Exception as e:
        print(f"[DB ERROR] {e}")
        return