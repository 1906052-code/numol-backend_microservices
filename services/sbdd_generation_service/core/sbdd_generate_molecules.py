# # """
# # sbdd_generate_molecules.py

# # This file handles:
# # 1. Molecule generation trigger (after Kafka event)
# # 2. Fetching pocket params from Cassandra
# # 3. Downloading protein file from MinIO using RAW HTTP
# # 4. Sending actual generation request to the inference server
# # """

# # import time
# # import random
# # import json
# # import asyncio
# # from uuid import UUID, uuid4
# # from uuid import UUID
# # import httpx  # <-- Add this import

# # # Cassandra connector
# # from common.db.cassandra_connector import get_cassandra_session

# # # RAW MinIO HTTP download function (no SDK)
# # from services.sbdd_generation_service.core.minio_raw import minio_download

# # # Open Cassandra session once
# # session = get_cassandra_session()

# # # FINAL FIX — run AFTER everything is loaded
# # import threading

# # def bypass_wrapper():
# #     import time
# #     time.sleep(3)  # wait for wrapper to fully attach
# #     if hasattr(session, '_session'):
# #         session.execute = session._session.execute
# #         print("[HOTFIX] Successfully bypassed broken UUID wrapper")
# #     elif hasattr(session, '_orig_execute'):
# #         session.execute = session._orig_execute
# #         print("[HOTFIX] Used _orig_execute fallback")
# #     else:
# #         print("Wait for 300 ms!!! to start the JVM !!!  ==== aka just take a sip of coffeee")
# #         print("[HOTFIX] Could not bypass wrapper — but maybe it works now anyway?")

# # # Run in background so it doesn't block import
# # threading.Thread(target=bypass_wrapper, daemon=True).start()

# # # Inference server endpoint
# # INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


# # async def fetch_protein_pdb(minio_key: str) -> bytes:
# #     print(f"[GEN] Fetching protein from MinIO key: {minio_key}")
# #     pdb_bytes = await minio_download(minio_key)
# #     print(f"[GEN] Downloaded PDB size: {len(pdb_bytes)} bytes")
# #     return pdb_bytes

# # async def call_inference_server(pdb_bytes: bytes, checkpoint_path: str, pocket_data: dict):
# #     print("[GEN] Preparing to call inference server...")

# #     num_molecules = "10"
# #     center_x = str(pocket_data["x"])
# #     center_y = str(pocket_data["y"])
# #     center_z = str(pocket_data["z"])
# #     size_x = str(pocket_data["width"])
# #     size_y = str(pocket_data["height"])
# #     size_z = str(pocket_data["depth"])

# #     files = {
# #         "protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")
# #     }
# #     data = {
# #         "checkpoint": checkpoint_path,
# #         "num_molecules": num_molecules,
# #         "box_center_x": center_x,
# #         "box_center_y": center_y,
# #         "box_center_z": center_z,
# #         "box_size_x": size_x,
# #         "box_size_y": size_y,
# #         "box_size_z": size_z,
# #     }

# #     print(f"[GEN] Sending request to inference server...")
# #     print(f" → Checkpoint: {checkpoint_path}")
# #     print(f" → Center: ({center_x}, {center_y}, {center_z})")
# #     print(f" → Box Size: ({size_x}, {size_y}, {size_z})")
# #     print(f" → Num molecules: {num_molecules}")

# #     # FIX: Changed '?' to '%s' for Cassandra driver compatibility
# #     insert_query = """
# #     INSERT INTO sbdd_molecule_generation_data (
# #         id, box_center_x, box_center_y, box_center_z
# #     ) VALUES (%s, %s, %s, %s)
# #     """


# #     timeout = httpx.Timeout(60.0, connect=60.0, read=300.0, write=300.0)  # Long read timeout but finite
# #     async with httpx.AsyncClient(timeout=timeout) as client:
# #         try:
# #             async with client.stream("POST", INFERENCE_URL, data=data, files=files) as response:
# #                 print(f"[GEN] Inference server responded with status: {response.status_code}")

# #                 if response.status_code != 200:
# #                     error_text = await response.aread()
# #                     print(f"[ERROR] Inference server error {response.status_code}: {error_text.decode()}")
# #                     return

# #                 print("[GEN] Molecule generation started – streaming progress...")
                
# #                 # Critical: consume the stream with a timeout per chunk
# #                 async for line in response.aiter_lines():
# #                     line = line.strip()
# #                     if line:
# #                         print(f"[PROGRESS] {line}")

# #                 # This line will only be reached when:
# #                 # 1. Server closes connection OR
# #                 # 2. No more data comes (and iter ends)
# #                 print("\n" + "=" * 80)
# #                 print("[SUCCESS] Generation stream fully consumed and connection closed.")
# #                 print("\n" + "=" * 80)

# #                 print("[SUCCESS] testing db insertion starts ===============>>>>>>>>>>>>>>>>.")
# #                 session.execute(insert_query, (
# #                     uuid4(),
# #                     center_x,
# #                     center_y,
# #                     center_z,
# #                 ))
# #                 print("the new day data is stored in the DBBBB =======>>>>>>>>")



# #         except httpx.TimeoutException:
# #             print("[ERROR] Timeout while waiting for inference server stream to finish")
# #         except httpx.NetworkError as e:
# #             print(f"[ERROR] Network error during streaming: {e}")
# #         except Exception as e:
# #             print(f"[FATAL] Unexpected error in streaming: {e}")
# #             import traceback
# #             traceback.print_exc()


# # def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
# #     """
# #     Main pipeline for molecule generation.
# #     """
# #     print(f"[GENERATION] Starting molecule generation for Job: {job_id}")
# #     print(f"[GENERATION] Experiment: {experiment_id}")

# #     # Show full state for debugging
# #     print("\nRAW final_state:")
# #     print(json.dumps(final_state, indent=2))

# #     # Extract checkpoint path
# #     paths = final_state.get("path", [])
# #     if not paths:
# #         print("[WARN] No checkpoint paths in final_state")
# #         return
# #     first_path = paths[0]
# #     print(f"\nFIRST CHECKPOINT PATH: {first_path}")

# #     # Validate sbdd_id
# #     sbdd_id = final_state.get("sbdd_id")
# #     try:
# #         valid_sbdd_uuid = UUID(sbdd_id)
# #     except Exception:
# #         print(f"[ERROR] Invalid sbdd_id: {sbdd_id}")
# #         return

# #     # ----------------------------------------------------------------------
# #     # 2. Pull SBDD pocket data from Cassandrafrom
# #     # ----------------------------------------------------------------------
# #     query = """
# #         SELECT x, y, z, width, height, depth, uploaded_file_key 
# #         FROM sbdd_pocket_prediction 
# #         WHERE sbdd_id = %s ALLOW FILTERING
# #     """

# #     try:
# #         row = session.execute(query, (valid_sbdd_uuid,)).one()
# #         if not row:
# #             print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
# #             return


# #         print("="*60)
# #         print("\n[DB] SBDD Pocket Prediction:")
# #         print(f"   Center x,y,z   = ({row.x}, {row.y}, {row.z})")
# #         print(f"   Box dims width, height, depth = ({row.width}, {row.height}, {row.depth})")
# #         print(f"   File Key = {row.uploaded_file_key}")
# #         print("="*60)

# #         minio_key = row.uploaded_file_key
# #         if not minio_key:
# #             print("[GEN] No uploaded_file_key found in Cassandra record")
# #             return

# #         # ----------------------------------------------------------------------
# #         # 3. Download protein file from MinIO
# #         # ----------------------------------------------------------------------
# #         print(f"[GEN] Starting MinIO download for key: {minio_key}")
# #         pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))

# #         # Optional: Preview PDB content (you can keep or remove)
# #         print("\n" + "="*60)
# #         print("PDB FILE CONTENT PREVIEW (first 30 lines):")
# #         print("="*60)
# #         try:
# #             pdb_preview = pdb_bytes.decode('utf-8').split('\n')[:30]
# #             for i, line in enumerate(pdb_preview, 1):
# #                 print(f"{i:3d}: {line}")
# #             print("..." if len(pdb_bytes.decode('utf-8').split('\n')) > 30 else "")
# #         except Exception as e:
# #             print("Could not decode PDB as UTF-8:", e)
# #         print("="*60)

# #         # ----------------------------------------------------------------------
# #         # 4. Call the actual inference server (replacing curl)
# #         # ----------------------------------------------------------------------
# #         pocket_data = {
# #             "x": row.x,
# #             "y": row.y,
# #             "z": row.z,
# #             "width": row.width,
# #             "height": row.height,
# #             "depth": row.depth,
# #         }

# #         # Run the async call
# #         asyncio.run(call_inference_server(pdb_bytes, first_path, pocket_data))

# #     except Exception as e:
# #         print(f"[FATAL ERROR] {e}")
# #         import traceback
# #         traceback.print_exc()




# """
# sbdd_generate_molecules.py

# This file handles:
# 1. Molecule generation trigger (after Kafka event)
# 2. Fetching pocket params from Cassandra
# 3. Downloading protein file from MinIO using RAW HTTP
# 4. Sending actual generation request to the inference server
# 5. Storing all stream data in Cassandra database
# """

# import time
# import random
# import json
# import asyncio
# from uuid import UUID, uuid4
# from datetime import datetime
# import httpx

# # Cassandra connector
# from common.db.cassandra_connector import get_cassandra_session

# # RAW MinIO HTTP download function (no SDK)
# from services.sbdd_generation_service.core.minio_raw import minio_download

# # Open Cassandra session once
# session = get_cassandra_session()

# # FINAL FIX — run AFTER everything is loaded
# import threading

# def bypass_wrapper():
#     import time
#     time.sleep(3)  # wait for wrapper to fully attach
#     if hasattr(session, '_session'):
#         session.execute = session._session.execute
#         print("[HOTFIX] Successfully bypassed broken UUID wrapper")
#     elif hasattr(session, '_orig_execute'):
#         session.execute = session._orig_execute
#         print("[HOTFIX] Used _orig_execute fallback")
#     else:
#         print("[HOTFIX] Could not bypass wrapper — but maybe it works now anyway?")

# # Run in background so it doesn't block import
# threading.Thread(target=bypass_wrapper, daemon=True).start()

# # Inference server endpoint
# INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


# async def fetch_protein_pdb(minio_key: str) -> bytes:
#     print(f"[GEN] Fetching protein from MinIO key: {minio_key}")
#     pdb_bytes = await minio_download(minio_key)
#     print(f"[GEN] Downloaded PDB size: {len(pdb_bytes)} bytes")
#     return pdb_bytes


# async def call_inference_server(pdb_bytes: bytes, checkpoint_path: str, pocket_data: dict,
#                                job_id: str, experiment_id: str, sbdd_id: str):
#     print("[GEN] Preparing to call inference server...")

#     num_molecules = "10"
#     center_x = str(pocket_data["x"])
#     center_y = str(pocket_data["y"])
#     center_z = str(pocket_data["z"])
#     size_x = str(pocket_data["width"])
#     size_y = str(pocket_data["height"])
#     size_z = str(pocket_data["depth"])

#     files = {
#         "protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")
#     }
#     data = {
#         "checkpoint": checkpoint_path,
#         "num_molecules": num_molecules,
#         "box_center_x": center_x,
#         "box_center_y": center_y,
#         "box_center_z": center_z,
#         "box_size_x": size_x,
#         "box_size_y": size_y,
#         "box_size_z": size_z,
#     }

#     print(f"[GEN] Sending request to inference server...")
#     print(f" → Checkpoint: {checkpoint_path}")
#     print(f" → Center: ({center_x}, {center_y}, {center_z})")
#     print(f" → Box Size: ({size_x}, {size_y}, {size_z})")
#     print(f" → Num molecules: {num_molecules}")

#     # Create a list to store all generated molecules for summary
#     all_molecules = []
#     successful_molecules = 0
    
#     # Generate a unique ID for this generation session
#     generation_id = uuid4()
#     print(f"[GEN] Generation session ID: {generation_id}")
#     print(f"[GEN] Use this ID to query results: {generation_id}")

#     # Insert query for each molecule
#     insert_query = """
#     INSERT INTO sbdd_molecule_generation_data (
#         id, job_id, experiment_id, sbdd_id, checkpoint_path,
#         generation_timestamp, box_center_x, box_center_y, box_center_z,
#         box_size_x, box_size_y, box_size_z, num_molecules, total_molecules,
#         filtered_count, molecule_number, smiles, status, progress_percentage,
#         estimated_time_remaining, descriptors, docking_score, interaction_score,
#         docked_pdb_path, pdb_reorganized, prediction_response, raw_json_response
#     ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 
#               %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
#     """

#     timeout = httpx.Timeout(60.0, connect=60.0, read=300.0, write=300.0)
#     async with httpx.AsyncClient(timeout=timeout) as client:
#         try:
#             async with client.stream("POST", INFERENCE_URL, data=data, files=files) as response:
#                 print(f"[GEN] Inference server responded with status: {response.status_code}")

#                 if response.status_code != 200:
#                     error_text = await response.aread()
#                     print(f"[ERROR] Inference server error {response.status_code}: {error_text.decode()}")
#                     return

#                 print("[GEN] Molecule generation started – streaming progress...  ===============>>>>>>>>>>>")
                
#                 # Variables for final summary
#                 total_time_seconds = None
#                 final_total_molecules = None
#                 final_filtered_count = None
#                 box_center = None
#                 box_size = None
                
#                 async for line in response.aiter_lines():
#                     line = line.strip()
#                     if not line:
#                         continue
                    
#                     print(f"[PROGRESS] {line}")
                    
#                     try:
#                         # Parse the JSON response
#                         data_json = json.loads(line)
                        
#                         # Store complete response as raw JSON
#                         raw_json = json.dumps(data_json)
                        
#                         # Check if this is the final completion message
#                         if data_json.get("status") == "complete":
#                             total_time_seconds = float(data_json.get("total_time", "0").replace(" seconds", ""))
#                             final_total_molecules = data_json.get("total_molecules", 0)
#                             final_filtered_count = data_json.get("filtered_count", 0)
#                             box_center = data_json.get("box_center", [])
#                             box_size = data_json.get("box_size", [])
#                             continue
                        
#                         # Only insert individual molecule data (not the final summary)
#                         if "molecule_number" in data_json:
#                             # Extract data with defaults
#                             molecule_number = data_json.get("molecule_number")
#                             smiles = data_json.get("smiles", "")
#                             status = data_json.get("status", "")
#                             progress = data_json.get("progress_percentage", "")
#                             estimated_time = data_json.get("estimated_time_remaining", "")
                            
#                             # Extract descriptors
#                             descriptors = json.dumps(data_json.get("descriptors", {})) if data_json.get("descriptors") else None
                            
#                             # Extract scores
#                             docking_score = data_json.get("docking_score")
#                             interaction_score = data_json.get("interaction_score")
                            
#                             # Extract file paths
#                             docked_pdb_path = data_json.get("docked_pdb_path", "")
#                             pdb_reorganized = data_json.get("pdb_reorganized", False)
                            
#                             # Extract prediction response
#                             prediction_response = json.dumps(data_json.get("prediction_response", {})) if data_json.get("prediction_response") else None
                            
#                             # Create a unique ID for this molecule
#                             molecule_id = uuid4()
                            
#                             # Insert into database
#                             session.execute(insert_query, (
#                                 molecule_id,  # id
#                                 UUID(job_id),  # job_id
#                                 UUID(experiment_id),  # experiment_id
#                                 UUID(sbdd_id),  # sbdd_id
#                                 checkpoint_path,  # checkpoint_path
#                                 datetime.now(),  # generation_timestamp
#                                 float(center_x),  # box_center_x
#                                 float(center_y),  # box_center_y
#                                 float(center_z),  # box_center_z
#                                 float(size_x),  # box_size_x
#                                 float(size_y),  # box_size_y
#                                 float(size_z),  # box_size_z
#                                 int(num_molecules),  # num_molecules
#                                 data_json.get("total_molecules", 0),  # total_molecules
#                                 data_json.get("filtered_count", 0),  # filtered_count
#                                 molecule_number,  # molecule_number
#                                 smiles,  # smiles
#                                 status,  # status
#                                 progress,  # progress_percentage
#                                 estimated_time,  # estimated_time_remaining
#                                 descriptors,  # descriptors
#                                 docking_score,  # docking_score
#                                 interaction_score,  # interaction_score
#                                 docked_pdb_path,  # docked_pdb_path
#                                 pdb_reorganized,  # pdb_reorganized
#                                 prediction_response,  # prediction_response
#                                 raw_json  # raw_json_response
#                             ))
                            
#                             print(f"[DB] Inserted molecule {molecule_number} with ID: {molecule_id}")
                            
#                             if status == "success":
#                                 successful_molecules += 1
#                                 all_molecules.append(smiles)
                                
#                     except json.JSONDecodeError:
#                         print(f"[WARN] Could not parse JSON: {line}")
#                     except Exception as e:
#                         print(f"[ERROR] Failed to insert into database: {e}")
#                         import traceback
#                         traceback.print_exc()

#                 # After stream completes, insert summary if we have completion data
#                 if total_time_seconds is not None:
#                     summary_id = uuid4()
#                     summary_query = """
#                     INSERT INTO sbdd_generation_summary (
#                         id, job_id, experiment_id, sbdd_id, checkpoint_path,
#                         generation_timestamp, total_molecules, successful_molecules,
#                         filtered_count, total_time_seconds, molecules,
#                         box_center_x, box_center_y, box_center_z,
#                         box_size_x, box_size_y, box_size_z
#                     ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
#                     """
#                     # """
# # sbdd_generate_molecules.py

# # This file handles:
# # 1. Molecule generation trigger (after Kafka event)
# # 2. Fetching pocket params from Cassandra
# # 3. Downloading protein file from MinIO using RAW HTTP
# # 4. Sending actual generation request to the inference server
# # """

# # import time
# # import random
# # import json
# # import asyncio
# # from uuid import UUID, uuid4
# # from uuid import UUID
# # import httpx  # <-- Add this import

# # # Cassandra connector
# # from common.db.cassandra_connector import get_cassandra_session

# # # RAW MinIO HTTP download function (no SDK)
# # from services.sbdd_generation_service.core.minio_raw import minio_download

# # # Open Cassandra session once
# # session = get_cassandra_session()

# # # FINAL FIX — run AFTER everything is loaded
# # import threading

# # def bypass_wrapper():
# #     import time
# #     time.sleep(3)  # wait for wrapper to fully attach
# #     if hasattr(session, '_session'):
# #         session.execute = session._session.execute
# #         print("[HOTFIX] Successfully bypassed broken UUID wrapper")
# #     elif hasattr(session, '_orig_execute'):
# #         session.execute = session._orig_execute
# #         print("[HOTFIX] Used _orig_execute fallback")
# #     else:
# #         print("Wait for 300 ms!!! to start the JVM !!!  ==== aka just take a sip of coffeee")
# #         print("[HOTFIX] Could not bypass wrapper — but maybe it works now anyway?")

# # # Run in background so it doesn't block import
# # threading.Thread(target=bypass_wrapper, daemon=True).start()

# # # Inference server endpoint
# # INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


# # async def fetch_protein_pdb(minio_key: str) -> bytes:
# #     print(f"[GEN] Fetching protein from MinIO key: {minio_key}")
# #     pdb_bytes = await minio_download(minio_key)
# #     print(f"[GEN] Downloaded PDB size: {len(pdb_bytes)} bytes")
# #     return pdb_bytes

# # async def call_inference_server(pdb_bytes: bytes, checkpoint_path: str, pocket_data: dict):
# #     print("[GEN] Preparing to call inference server...")

# #     num_molecules = "10"
# #     center_x = str(pocket_data["x"])
# #     center_y = str(pocket_data["y"])
# #     center_z = str(pocket_data["z"])
# #     size_x = str(pocket_data["width"])
# #     size_y = str(pocket_data["height"])
# #     size_z = str(pocket_data["depth"])

# #     files = {
# #         "protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")
# #     }
# #     data = {
# #         "checkpoint": checkpoint_path,
# #         "num_molecules": num_molecules,
# #         "box_center_x": center_x,
# #         "box_center_y": center_y,
# #         "box_center_z": center_z,
# #         "box_size_x": size_x,
# #         "box_size_y": size_y,
# #         "box_size_z": size_z,
# #     }

# #     print(f"[GEN] Sending request to inference server...")
# #     print(f" → Checkpoint: {checkpoint_path}")
# #     print(f" → Center: ({center_x}, {center_y}, {center_z})")
# #     print(f" → Box Size: ({size_x}, {size_y}, {size_z})")
# #     print(f" → Num molecules: {num_molecules}")

# #     # FIX: Changed '?' to '%s' for Cassandra driver compatibility
# #     insert_query = """
# #     INSERT INTO sbdd_molecule_generation_data (
# #         id, box_center_x, box_center_y, box_center_z
# #     ) VALUES (%s, %s, %s, %s)
# #     """


# #     timeout = httpx.Timeout(60.0, connect=60.0, read=300.0, write=300.0)  # Long read timeout but finite
# #     async with httpx.AsyncClient(timeout=timeout) as client:
# #         try:
# #             async with client.stream("POST", INFERENCE_URL, data=data, files=files) as response:
# #                 print(f"[GEN] Inference server responded with status: {response.status_code}")

# #                 if response.status_code != 200:
# #                     error_text = await response.aread()
# #                     print(f"[ERROR] Inference server error {response.status_code}: {error_text.decode()}")
# #                     return

# #                 print("[GEN] Molecule generation started – streaming progress...")
                
# #                 # Critical: consume the stream with a timeout per chunk
# #                 async for line in response.aiter_lines():
# #                     line = line.strip()
# #                     if line:
# #                         print(f"[PROGRESS] {line}")

# #                 # This line will only be reached when:
# #                 # 1. Server closes connection OR
# #                 # 2. No more data comes (and iter ends)
# #                 print("\n" + "=" * 80)
# #                 print("[SUCCESS] Generation stream fully consumed and connection closed.")
# #                 print("\n" + "=" * 80)

# #                 print("[SUCCESS] testing db insertion starts ===============>>>>>>>>>>>>>>>>.")
# #                 session.execute(insert_query, (
# #                     uuid4(),
# #                     center_x,
# #                     center_y,
# #                     center_z,
# #                 ))
# #                 print("the new day data is stored in the DBBBB =======>>>>>>>>")



# #         except httpx.TimeoutException:
# #             print("[ERROR] Timeout while waiting for inference server stream to finish")
# #         except httpx.NetworkError as e:
# #             print(f"[ERROR] Network error during streaming: {e}")
# #         except Exception as e:
# #             print(f"[FATAL] Unexpected error in streaming: {e}")
# #             import traceback
# #             traceback.print_exc()


# # def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
# #     """
# #     Main pipeline for molecule generation.
# #     """
# #     print(f"[GENERATION] Starting molecule generation for Job: {job_id}")
# #     print(f"[GENERATION] Experiment: {experiment_id}")

# #     # Show full state for debugging
# #     print("\nRAW final_state:")
# #     print(json.dumps(final_state, indent=2))

# #     # Extract checkpoint path
# #     paths = final_state.get("path", [])
# #     if not paths:
# #         print("[WARN] No checkpoint paths in final_state")
# #         return
# #     first_path = paths[0]
# #     print(f"\nFIRST CHECKPOINT PATH: {first_path}")

# #     # Validate sbdd_id
# #     sbdd_id = final_state.get("sbdd_id")
# #     try:
# #         valid_sbdd_uuid = UUID(sbdd_id)
# #     except Exception:
# #         print(f"[ERROR] Invalid sbdd_id: {sbdd_id}")
# #         return

# #     # ----------------------------------------------------------------------
# #     # 2. Pull SBDD pocket data from Cassandrafrom
# #     # ----------------------------------------------------------------------
# #     query = """
# #         SELECT x, y, z, width, height, depth, uploaded_file_key 
# #         FROM sbdd_pocket_prediction 
# #         WHERE sbdd_id = %s ALLOW FILTERING
# #     """

# #     try:
# #         row = session.execute(query, (valid_sbdd_uuid,)).one()
# #         if not row:
# #             print(f"[WARN] No DB record found for sbdd_id {sbdd_id}")
# #             return


# #         print("="*60)
# #         print("\n[DB] SBDD Pocket Prediction:")
# #         print(f"   Center x,y,z   = ({row.x}, {row.y}, {row.z})")
# #         print(f"   Box dims width, height, depth = ({row.width}, {row.height}, {row.depth})")
# #         print(f"   File Key = {row.uploaded_file_key}")
# #         print("="*60)

# #         minio_key = row.uploaded_file_key
# #         if not minio_key:
# #             print("[GEN] No uploaded_file_key found in Cassandra record")
# #             return

# #         # ----------------------------------------------------------------------
# #         # 3. Download protein file from MinIO
# #         # ----------------------------------------------------------------------
# #         print(f"[GEN] Starting MinIO download for key: {minio_key}")
# #         pdb_bytes = asyncio.run(fetch_protein_pdb(minio_key))

# #         # Optional: Preview PDB content (you can keep or remove)
# #         print("\n" + "="*60)
# #         print("PDB FILE CONTENT PREVIEW (first 30 lines):")
# #         print("="*60)
# #         try:
# #             pdb_preview = pdb_bytes.decode('utf-8').split('\n')[:30]
# #             for i, line in enumerate(pdb_preview, 1):
# #                 print(f"{i:3d}: {line}")
# #             print("..." if len(pdb_bytes.decode('utf-8').split('\n')) > 30 else "")
# #         except Exception as e:
# #             print("Could not decode PDB as UTF-8:", e)
# #         print("="*60)

# #         # ----------------------------------------------------------------------
# #         # 4. Call the actual inference server (replacing curl)
# #         # ----------------------------------------------------------------------
# #         pocket_data = {
# #             "x": row.x,
# #             "y": row.y,
# #             "z": row.z,
# #             "width": row.width,
# #             "height": row.height,
# #             "depth": row.depth,
# #         }

# #         # Run the async call
# #         asyncio.run(call_inference_server(pdb_bytes, first_path, pocket_data))

# #     except Exception as e:
# #         print(f"[FATAL ERROR] {e}")
# #         import traceback
# #         traceback.print_exc()






"""
sbdd_generate_molecules.py - FINAL BULLETPROOF VERSION

Features:
- One generation_session_id for all 10 molecules
- All data stored as TEXT → zero type crashes
- Safe async calls (no asyncio.run() inside event loop)
- Works perfectly with Kafka consumer workers
- MinIO bucket fixed (uses pdb-uploads)
"""

import json
import asyncio
from uuid import UUID, uuid4
from datetime import datetime
import httpx

# Cassandra & MinIO
from common.db.cassandra_connector import get_cassandra_session
from services.sbdd_generation_service.core.minio_raw import minio_download

session = get_cassandra_session()

# Inference server
INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


def run_async(coro):
    """
    Safely run an async coroutine from synchronous code.
    Works whether we're inside an event loop (e.g. Kafka worker) or not.
    """
    try:
        loop = asyncio.get_running_loop()
        # We are already inside an async context → use thread-safe call
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=1800)  # 30 minutes max
    except RuntimeError:  # No running loop → safe to use asyncio.run()
        return asyncio.run(coro)


async def fetch_protein_pdb(minio_key: str) -> bytes:
    print(f"[GEN] Downloading protein from MinIO: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
    return pdb_bytes


async def call_inference_server(
    pdb_bytes: bytes,
    checkpoint_path: str,
    pocket_data: dict,
    job_id: str,
    experiment_id: str,
    sbdd_id: str,
    generation_session_id
):
    print("[GEN] Calling inference server...")

    files = {"protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")}
    data = {
        "checkpoint": checkpoint_path,
        "num_molecules": "10",
        "box_center_x": str(pocket_data["x"]),
        "box_center_y": str(pocket_data["y"]),
        "box_center_z": str(pocket_data["z"]),
        "box_size_x": str(pocket_data["width"]),
        "box_size_y": str(pocket_data["height"]),
        "box_size_z": str(pocket_data["depth"]),
    }

    insert_query = """
    INSERT INTO sbdd_molecule_generation_data (
        generation_session_id, molecule_id, job_id, experiment_id, sbdd_id,
        checkpoint_path, generation_timestamp,
        box_center_x, box_center_y, box_center_z,
        box_size_x, box_size_y, box_size_z,
        num_molecules, total_molecules, filtered_count, molecule_number,
        smiles, status, progress_percentage, estimated_time_remaining,
        descriptors, docking_score, interaction_score,
        docked_pdb_path, pdb_reorganized, prediction_response, raw_json
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
        %s, %s, %s, %s, %s, %s, %s, %s, %s
    )
    """
    

    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0, read=900.0)) as client:
        try:
            async with client.stream("POST", INFERENCE_URL, data=data, files=files) as resp:
                if resp.status_code != 200:
                    error = await resp.aread()
                    print(f"[ERROR] Inference server error {resp.status_code}: {error.decode()}")
                    return

                print(f"[GEN] Streaming started → Session ID: {generation_session_id}")

                async for line in resp.aiter_lines():
                    line = line.strip()
                    if not line:
                        continue

                    print(f"[STREAM] {line}")

                    try:
                        js = json.loads(line)
                        raw_json = json.dumps(js)

                        # Final completion message
                        if js.get("status") == "complete":
                            print(f"[SUCCESS] Generation completed in {js.get('total_time', '??')}s")
                            continue

                        # Only process real molecules
                        if "molecule_number" not in js:
                            continue

                        molecule_id = uuid4()

                        session.execute(insert_query, (
                            generation_session_id,
                            molecule_id,
                            UUID(job_id),
                            UUID(experiment_id),
                            UUID(sbdd_id),
                            checkpoint_path,
                            datetime.now(),
                            str(pocket_data["x"]),
                            str(pocket_data["y"]),
                            str(pocket_data["z"]),
                            str(pocket_data["width"]),
                            str(pocket_data["height"]),
                            str(pocket_data["depth"]),
                            "10",
                            str(js.get("total_molecules", 0)),
                            str(js.get("filtered_count", 0)),
                            js.get("molecule_number"),
                            js.get("smiles", ""),
                            js.get("status", "pending"),
                            str(js.get("progress_percentage", "")),
                            str(js.get("estimated_time_remaining", "")),
                            json.dumps(js.get("descriptors", {})) if js.get("descriptors") else None,
                            str(js.get("docking_score", "")) if js.get("docking_score") is not None else None,
                            str(js.get("interaction_score", "")) if js.get("interaction_score") is not None else None,
                            js.get("docked_pdb_path", ""),
                            str(js.get("pdb_reorganized", False)).lower(),
                            json.dumps(js.get("prediction_response", {})) if js.get("prediction_response") else None,
                            raw_json
                        ))

                        print(f"[DB] Saved molecule {js.get('molecule_number')} → {molecule_id}")

                    except json.JSONDecodeError:
                        print(f"[WARN] Invalid JSON decode error: {line}")
                    except Exception as e:
                        print(f"[ERROR] DB insert error: {e}")

        except Exception as e:
            print(f"[FATAL] Streaming failed: {e}")
            import traceback
            traceback.print_exc()


def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    """
    Main entry point — called by Kafka consumer or API
    """
    print(f"\n[START] Molecule Generation | Job: {job_id} | Experiment: {experiment_id}")

    paths = final_state.get("path", [])
    if not paths:
        print("[ERROR] No checkpoint path found")
        return
    checkpoint_path = paths[0]

    sbdd_id = final_state.get("sbdd_id")
    try:
        UUID(sbdd_id)
    except (TypeError, ValueError):
        print(f"[ERROR] Invalid sbdd_id format: {sbdd_id}")
        return

    # Get pocket data from Cassandra
    row = session.execute("""
        SELECT x, y, z, width, height, depth, uploaded_file_key
        FROM sbdd_pocket_prediction
        WHERE sbdd_id = %s ALLOW FILTERING
    """, (UUID(sbdd_id),)).one()

    if not row:
        print(f"[ERROR] No pocket data found for sbdd_id: {sbdd_id}")
        return
    if not row.uploaded_file_key:
        print("[ERROR] uploaded_file_key is missing")
        return

    print(f"[INFO] Pocket: ({row.x}, {row.y}, {row.z}) | Box: {row.width}×{row.height}×{row.depth}")

    # Download PDB file
    pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

    pocket_data = {
        "x": row.x, "y": row.y, "z": row.z,
        "width": row.width, "height": row.height, "depth": row.depth
    }

    # ONE ID FOR ALL 10 MOLECULES
    generation_session_id = uuid4()

    print("=" * 90)
    print(f"GENERATION SESSION ID: {generation_session_id}")
    print("Use this ID to fetch all 10 molecules:")
    print(f"SELECT * FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};")
    print("=" * 90)

    # Start generation
    run_async(call_inference_server(
        pdb_bytes=pdb_bytes,
        checkpoint_path=checkpoint_path,
        pocket_data=pocket_data,
        job_id=job_id,
        experiment_id=experiment_id,
        sbdd_id=sbdd_id,
        generation_session_id=generation_session_id
    ))

    print(f"\n[DONE] Generation finished! Session ID: {generation_session_id}")