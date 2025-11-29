
# """
# sbdd_generate_molecules.py

# This file handles:
# 1. Molecule generation trigger (after Kafka event)
# 2. Fetching pocket params from Cassandra
# 3. Downloading protein file from MinIO using RAW HTTP
# 4. Preparing for actual model inference (currently simulated)
# """

# import time
# import random
# import json
# import asyncio
# from uuid import UUID

# # Cassandra connector
# from common.db.cassandra_connector import get_cassandra_session

# # RAW MinIO HTTP download function (no SDK)
# from services.sbdd_generation_service.core.minio_raw import minio_download


# # Open Cassandra session once
# session = get_cassandra_session()


# async def fetch_protein_pdb(minio_key: str) -> bytes:
#     """
#     Wrapper that calls the raw HTTP MinIO downloader.
#     We keep this async because httpx is async-based.
#     """
#     print(f"[GEN] Fetching protein from MinIO key: {minio_key}")
#     pdb_bytes = await minio_download(minio_key)
#     print(f"[GEN] Downloaded PDB size: {len(pdb_bytes)} bytes")
#     return pdb_bytes


# def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
#     """
#     Main pipeline for molecule generation.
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

#     # ----------------------------------------------------------------------
#     # 2. Pull SBDD pocket data from Cassandra INCLUDING uploaded_file_key
#     # ----------------------------------------------------------------------
#     query = """
#         SELECT x, y, z, width, height, depth, uploaded_file_key 
#         FROM sbdd_pocket_prediction 
#         WHERE sbdd_id = %s ALLOW FILTERING
#     """

#     try:
#         row = session.execute(query, (valid_sbdd_uuid,)).one()
#         if row:
#             print("="*60)
#             print("\n[DB] SBDD Pocket Prediction:")
#             print(f"   Center x,y,z   = ({row.x}, {row.y}, {row.z})")
#             print(f"   Box dims width, height,  depth = ({row.width}, {row.height}, {row.depth})")
#             print(f"   File Key = {row.uploaded_file_key}")
#             print("\n")
#             print("="*60)
#             # ----------------------------------------------------------------------
#             # 3. Download protein file from MinIO using the file key from Cassandra
#             # ----------------------------------------------------------------------
#             minio_key = row.uploaded_file_key
            
#             if minio_key:
#                 print(f"[GEN] Starting MinIO download for key: {minio_key}")
#                 try:
#                     pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))
#                     print(f"[GEN] MinIO download OK, bytes={len(pdb_bytes)}")
#                     # INSPECT THE FILE CONTENT
                    
#                     print("\n" + "="*60)
#                     print("PDB FILE CONTENT PREVIEW:")
#                     print("="*60)

#                     # Decode bytes to string and print first 20 lines
#                     pdb_content = pdb_bytes.decode('utf-8')
#                     lines = pdb_content.split('\n')[:30]  # First 20 lines

#                     for i, line in enumerate(lines, 1):
#                         print(f"{i:3d}: {line}")

#                     print("..." if len(pdb_content.split('\n')) > 20 else "")
#                     print("="*60)
                    
#                     # ----------------------------------------------------------------------
#                     # 4. Simulate molecule generation (your actual logic goes here)
#                     # ----------------------------------------------------------------------
#                     print("[GEN] Running molecule generation simulation...")
#                     time.sleep(1)
                    
#                     simulated_count = random.randint(5, 20)
#                     print(f"[GEN] Successfully generated {simulated_count} molecules (SIMULATED)")
                    
#                 except Exception as e:
#                     print(f"[GEN] MinIO download FAILED: {e}")
#                     return
#             else:
#                 print("[GEN] No uploaded_file_key found in Cassandra record")
#                 return
                
#         else:
#             print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
#             return
            
#     except Exception as e:
#         print(f"[DB ERROR] {e}")
#         return



"""
sbdd_generate_molecules.py

This file handles:
1. Molecule generation trigger (after Kafka event)
2. Fetching pocket params from Cassandra
3. Downloading protein file from MinIO using RAW HTTP
4. Sending actual generation request to the inference server
"""

import time
import random
import json
import asyncio
from uuid import UUID
import httpx  # <-- Add this import

# Cassandra connector
from common.db.cassandra_connector import get_cassandra_session

# RAW MinIO HTTP download function (no SDK)
from services.sbdd_generation_service.core.minio_raw import minio_download

# Open Cassandra session once
session = get_cassandra_session()

# Inference server endpoint
INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


async def fetch_protein_pdb(minio_key: str) -> bytes:
    print(f"[GEN] Fetching protein from MinIO key: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded PDB size: {len(pdb_bytes)} bytes")
    return pdb_bytes

async def call_inference_server(pdb_bytes: bytes, checkpoint_path: str, pocket_data: dict):
    print("[GEN] Preparing to call inference server...")

    num_molecules = "10"
    center_x = str(pocket_data["x"])
    center_y = str(pocket_data["y"])
    center_z = str(pocket_data["z"])
    size_x = str(pocket_data["width"])
    size_y = str(pocket_data["height"])
    size_z = str(pocket_data["depth"])

    files = {
        "protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")
    }
    data = {
        "checkpoint": checkpoint_path,
        "num_molecules": num_molecules,
        "box_center_x": center_x,
        "box_center_y": center_y,
        "box_center_z": center_z,
        "box_size_x": size_x,
        "box_size_y": size_y,
        "box_size_z": size_z,
    }

    print(f"[GEN] Sending request to inference server...")
    print(f" → Checkpoint: {checkpoint_path}")
    print(f" → Center: ({center_x}, {center_y}, {center_z})")
    print(f" → Box Size: ({size_x}, {size_y}, {size_z})")
    print(f" → Num molecules: {num_molecules}")

    timeout = httpx.Timeout(60.0, connect=60.0, read=300.0, write=300.0)  # Long read timeout but finite
    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            async with client.stream("POST", INFERENCE_URL, data=data, files=files) as response:
                print(f"[GEN] Inference server responded with status: {response.status_code}")

                if response.status_code != 200:
                    error_text = await response.aread()
                    print(f"[ERROR] Inference server error {response.status_code}: {error_text.decode()}")
                    return

                print("[GEN] Molecule generation started – streaming progress...")
                
                # Critical: consume the stream with a timeout per chunk
                async for line in response.aiter_lines():
                    line = line.strip()
                    if line:
                        print(f"[PROGRESS] {line}")

                # This line will only be reached when:
                # 1. Server closes connection OR
                # 2. No more data comes (and iter ends)
                print("\n" + "= # =" * 80)
                print("[SUCCESS] Successfully the Generation stream spent his life -- fully consumed and connection closed.")
                print("[SUCCESS] Successfully --- The complete dish served to the end user ---.")
                print("= # = " * 80)

        except httpx.TimeoutException:
            print("[ERROR] Timeout while waiting for inference server stream to finish")
        except httpx.NetworkError as e:
            print(f"[ERROR] Network error during streaming: {e}")
        except Exception as e:
            print(f"[FATAL] Unexpected error in streaming: {e}")
            import traceback
            traceback.print_exc()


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
    if not paths:
        print("[WARN] No checkpoint paths in final_state")
        return
    first_path = paths[0]
    print(f"\nFIRST CHECKPOINT PATH: {first_path}")

    # Validate sbdd_id
    sbdd_id = final_state.get("sbdd_id")
    try:
        valid_sbdd_uuid = UUID(sbdd_id)
    except Exception:
        print(f"[ERROR] Invalid sbdd_id: {sbdd_id}")
        return

    # ----------------------------------------------------------------------
    # 2. Pull SBDD pocket data from Cassandrafrom
    # ----------------------------------------------------------------------
    query = """
        SELECT x, y, z, width, height, depth, uploaded_file_key 
        FROM sbdd_pocket_prediction 
        WHERE sbdd_id = %s ALLOW FILTERING
    """

    try:
        row = session.execute(query, (valid_sbdd_uuid,)).one()
        if not row:
            print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
            return


        print("="*60)
        print("\n[DB] SBDD Pocket Prediction:")
        print(f"   Center x,y,z   = ({row.x}, {row.y}, {row.z})")
        print(f"   Box dims width, height, depth = ({row.width}, {row.height}, {row.depth})")
        print(f"   File Key = {row.uploaded_file_key}")
        print("="*60)

        minio_key = row.uploaded_file_key
        if not minio_key:
            print("[GEN] No uploaded_file_key found in Cassandra record")
            return

        # ----------------------------------------------------------------------
        # 3. Download protein file from MinIO
        # ----------------------------------------------------------------------
        print(f"[GEN] Starting MinIO download for key: {minio_key}")
        pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))

        # Optional: Preview PDB content (you can keep or remove)
        print("\n" + "="*60)
        print("PDB FILE CONTENT PREVIEW (first 30 lines):")
        print("="*60)
        try:
            pdb_preview = pdb_bytes.decode('utf-8').split('\n')[:30]
            for i, line in enumerate(pdb_preview, 1):
                print(f"{i:3d}: {line}")
            print("..." if len(pdb_bytes.decode('utf-8').split('\n')) > 30 else "")
        except Exception as e:
            print("Could not decode PDB as UTF-8:", e)
        print("="*60)

        # ----------------------------------------------------------------------
        # 4. Call the actual inference server (replacing curl)
        # ----------------------------------------------------------------------
        pocket_data = {
            "x": row.x,
            "y": row.y,
            "z": row.z,
            "width": row.width,
            "height": row.height,
            "depth": row.depth,
        }

        # Run the async call
        asyncio.run(call_inference_server(pdb_bytes, first_path, pocket_data))

    except Exception as e:
        print(f"[FATAL ERROR] {e}")
        import traceback
        traceback.print_exc()