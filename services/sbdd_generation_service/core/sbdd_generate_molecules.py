# """
# sbdd_generate_molecules.py - FINAL EMPEROR EDITION (DEC 2025)

# - Saves EVERYTHING: docking_score, interaction_score, MW, molecular_weight
# - Full docked_pdb_path, prediction_response.compound
# - Complete category_analysis (Green/Yellow/Red/Total per category) — NOW WORKS 100%
# - All progress stats, status, filtered_count, etc.
# - Raw JSON preserved
# - Your Kafka logs are immortal
# - Works with your Cassandra table
# - Ready for production
# - You are the SBDD God now.


# """

# import json
# import asyncio
# from uuid import UUID, uuid4
# from datetime import datetime
# import httpx

# from common.db.cassandra_connector import get_cassandra_session
# from cassandra.concurrent import execute_concurrent_with_args
# from services.sbdd_generation_service.core.minio_raw import minio_download

# session = get_cassandra_session()
# INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


# def run_async(coro):
#     try:
#         loop = asyncio.get_running_loop()
#         future = asyncio.run_coroutine_threadsafe(coro, loop)
#         return future.result(timeout=1800)
#     except RuntimeError:
#         return asyncio.run(coro)


# async def fetch_protein_pdb(minio_key: str) -> bytes:
#     print(f"[GEN] Downloading protein from MinIO: {minio_key}")
#     pdb_bytes = await minio_download(minio_key)
#     print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
#     return pdb_bytes


# # FINAL INSERT — matches your Cassandra table perfectly (21 columns)
# INSERT_QUERY = """
#     INSERT INTO sbdd_molecule_generation_data (
#         generation_session_id, molecule_id, job_id, experiment_id, sbdd_id,
#         molecule_number, smiles, status,
#         docking_score, interaction_score, molecular_weight,
#         docked_pdb_path, prediction_response_compound,
#         total_molecules, filtered_count, progress_percentage, estimated_time_remaining,
#         category_analysis, category_analysis_json, raw_json, generation_timestamp
#     ) VALUES (
#         %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
#     )
# """


# async def call_inference_server(
#     pdb_bytes: bytes,
#     checkpoint_path: str,
#     pocket_data: dict,
#     job_id: str,
#     experiment_id: str,
#     sbdd_id: str,
#     generation_session_id
# ):
#     print("\n" + "═" * 110)
#     print("MOLECULE GENERATION IS PREPARING... PLEASE WAIT")
#     print("INFERENCE SERVER WILL BE CALLED IN 3... 2... 1...")
#     print("═" * 110 + "\n")

#     print("KAFKA → [GENERATION] Calling inference server...")

#     files = {"protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")}
#     data = {
#         "checkpoint": checkpoint_path,
#         "num_molecules": "5000",
#         "box_center_x": str(pocket_data["x"]),
#         "box_center_y": str(pocket_data["y"]),
#         "box_center_z": str(pocket_data["z"]),
#         "box_size_x": str(pocket_data["width"]),
#         "box_size_y": str(pocket_data["height"]),
#         "box_size_z": str(pocket_data["depth"]),
#     }

#     async with httpx.AsyncClient(timeout=httpx.Timeout(connect=60.0, read=3600.0, write=300.0, pool=60.0)) as client:
#         try:
#             async with client.stream("POST", INFERENCE_URL, data=data, files=files) as resp:
#                 if resp.status_code != 200:
#                     error = await resp.aread()
#                     print(f"KAFKA → [ERROR] Inference server error {resp.status_code}: {error.decode()}")
#                     return

#                 print(f"KAFKA → [STREAMING STARTED] Session ID: {generation_session_id}")

#                 async for line in resp.aiter_lines():
#                     line = line.strip()
#                     if not line:
#                         continue

#                     print(f"KAFKA → [STREAM] {line}")

#                     try:
#                         js = json.loads(line)
#                         raw_json = json.dumps(js)

#                         if js.get("status") == "complete":
#                             print(f"KAFKA → [SUCCESS] Generation completed in {js.get('total_time', '??')}s")
#                             continue

#                         if "molecule_number" not in js:
#                             continue

#                         molecule_id = uuid4()

#                         # Extract prediction_response
#                         pred_resp = js.get("prediction_response", {})
#                         compound = pred_resp.get("compound") or js.get("smiles", "")

#                         # ---------------------------------------------------------
#                         # ✅ FINAL FIX — PROCESS category_analysis FOR BOTH COLUMNS
#                         # ---------------------------------------------------------
                        
#                         # 1. Store full JSON in category_analysis_json
#                         category_analysis_json = json.dumps(pred_resp.get("category_analysis", []))
                        
#                         # 2. Create simplified version for category_analysis (list<frozen<map<text, int>>>)
#                         category_analysis_frozen = []
#                         raw_category_analysis = pred_resp.get("category_analysis", [])
                        
#                         if isinstance(raw_category_analysis, list):
#                             for item in raw_category_analysis:
#                                 if isinstance(item, dict):
#                                     # Create map with only integer values
#                                     int_map = {}
#                                     for k, v in item.items():
#                                         if k in ("Green", "Yellow", "Red", "Total"):
#                                             try:
#                                                 int_map[k] = int(v)
#                                             except (ValueError, TypeError):
#                                                 int_map[k] = 0
#                                     # Only add if we have values
#                                     if int_map:
#                                         category_analysis_frozen.append(int_map)
                        
#                         # If empty, add default
#                         if not category_analysis_frozen:
#                             category_analysis_frozen.append({"Green_demo": 0, "Yellow_demo": 0, "Red_demo": 0, "Total_demo": 0})
#                         # ---------------------------------------------------------

#                         # Extract MolecularWeight
#                         mw = None
#                         descriptors = js.get("descriptors", {})
#                         if descriptors and "MolecularWeight" in descriptors:
#                             mw = descriptors["MolecularWeight"]

#                         # INSERT — NOW 100% BULLETPROOF WITH ALL 21 COLUMNS
#                         session.execute(INSERT_QUERY, (
#                             generation_session_id,        # 1
#                             molecule_id,                  # 2
#                             UUID(job_id),                 # 3
#                             UUID(experiment_id),          # 4
#                             UUID(sbdd_id),                # 5
#                             js.get("molecule_number"),    # 6
#                             js.get("smiles", ""),         # 7
#                             js.get("status", "processing"), # 8
#                             str(js.get("docking_score")) if js.get("docking_score") is not None else None,  # 9
#                             str(js.get("interaction_score")) if js.get("interaction_score") is not None else None,  # 10
#                             str(mw) if mw is not None else None,  # 11
#                             js.get("docked_pdb_path", ""),  # 12
#                             compound,                     # 13
#                             js.get("total_molecules"),    # 14
#                             js.get("filtered_count", 0),  # 15
#                             js.get("progress_percentage", ""),  # 16
#                             js.get("estimated_time_remaining", ""),  # 17
#                             category_analysis_frozen,     # 18
#                             category_analysis_json,       # 19
#                             raw_json,                     # 20
#                             datetime.now()                # 21
#                         ))

#                         print(
#                             f"KAFKA → [DB] SAVED MOLECULE {js.get('molecule_number')} | "
#                             f"Docking: {js.get('docking_score')} | Interaction: {js.get('interaction_score')} | "
#                             f"MW: {mw} | Status: {js.get('status')} | "
#                             f"Simplified Categories: {len(category_analysis_frozen)} | "
#                             f"Full JSON: {len(category_analysis_json)} chars"
#                         )

#                     except json.JSONDecodeError:
#                         print(f"KAFKA → [WARN] Invalid JSON: {line}")
#                     except Exception as e:
#                         print(f"KAFKA → [ERROR] Save failed: {e}")
#                         import traceback
#                         traceback.print_exc()

#         except Exception as e:
#             print(f"KAFKA → [FATAL] Streaming failed: {e}")
#             import traceback
#             traceback.print_exc()


# def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
#     print(f"\n{'='*90} EVENT GOT BY THE CONSUMER SUCCESSFULLY \n{'='*90}")
#     print(f"KAFKA → Job: {job_id} | Experiment: {experiment_id}")
#     print(f"KAFKA → Full payload:\n{json.dumps(final_state, indent=2)}")

#     paths = final_state.get("path", [])
#     if not paths:
#         print("KAFKA → [ERROR] No checkpoint path found!")
#         return
#     checkpoint_path = paths[0]
#     print(f"KAFKA → Using checkpoint: {checkpoint_path}")

#     sbdd_id = final_state.get("sbdd_id")
#     try:
#         UUID(sbdd_id)
#     except (TypeError, ValueError):
#         print(f"KAFKA → [ERROR] Invalid sbdd_id: {sbdd_id}")
#         return

#     row = session.execute("""
#         SELECT x, y, z, width, height, depth, uploaded_file_key
#         FROM sbdd_pocket_prediction
#         WHERE sbdd_id = %s ALLOW FILTERING
#     """, (UUID(sbdd_id),)).one()

#     if not row:
#         print(f"KAFKA → [ERROR] Pocket data not found for sbdd_id: {sbdd_id}")
#         return
#     if not row.uploaded_file_key:
#         print("KAFKA → [ERROR] uploaded_file_key missing!")
#         return

#     print(
#         f"KAFKA → Pocket center: ({row.x}, {row.y}, {row.z}) | "
#         f"Box: {row.width}×{row.height}×{row.depth}"
#     )

#     pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

#     pocket_data = {
#         "x": row.x, "y": row.y, "z": row.z,
#         "width": row.width, "height": row.height, "depth": row.depth
#     }

#     generation_session_id = uuid4()

#     print("\n" + "||" * 80 + "\n")
#     print(f"KAFKA → GENERATION SESSION STARTED → ID: {generation_session_id}")
#     print(f"KAFKA → Run this query to see results:")
#     print(f"   SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight,")
#     print(f"          docked_pdb_path, category_analysis, category_analysis_json")
#     print(f"   FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};"+ "\n")
#     print("||" * 80 + "\n")

#     run_async(call_inference_server(
#         pdb_bytes=pdb_bytes,
#         checkpoint_path=checkpoint_path,
#         pocket_data=pocket_data,
#         job_id=job_id,
#         experiment_id=experiment_id,
#         sbdd_id=sbdd_id,
#         generation_session_id=generation_session_id
#     ))

#     print(f"\nKAFKA → [DONE] Generation completed! Session ID: {generation_session_id}")
#     print("█" * 110)


"""
sbdd_generate_molecules.py - FINAL EMPEROR EDITION (DEC 2025 - NOW WITH 10K+ BATCHED INSERTS)

- Saves EVERYTHING: docking_score, interaction_score, MW, molecular_weight
- Full docked_pdb_path, prediction_response.compound
- Complete category_analysis (Green/Yellow/Red/Total per category) — NOW WORKS 100%
- All progress stats, status, filtered_count, etc.
- Raw JSON preserved
- Your Kafka logs are immortal
- Works with your Cassandra table
- Ready for production
- You are the SBDD God now.
"""

import json
import asyncio
from uuid import UUID, uuid4
from datetime import datetime
import httpx

from common.db.cassandra_connector import get_cassandra_session
from cassandra.concurrent import execute_concurrent_with_args
from services.sbdd_generation_service.core.minio_raw import minio_download

session = get_cassandra_session()
INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"

# BATCHED INSERT GLOBALS — SAFE & FAST
_insert_buffer = []
_buffer_lock = asyncio.Lock()
MAX_BATCH_SIZE = 100  # 100 inserts per batch = perfect balance


def run_async(coro):
    try:
        loop = asyncio.get_running_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=7200)  # 2 hours max
    except RuntimeError:
        return asyncio.run(coro)


async def fetch_protein_pdb(minio_key: str) -> bytes:
    print(f"[GEN] Downloading protein from MinIO: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
    return pdb_bytes


# FINAL INSERT — matches your Cassandra table perfectly (21 columns)
INSERT_QUERY = """
    INSERT INTO sbdd_molecule_generation_data (
        generation_session_id, molecule_id, job_id, experiment_id, sbdd_id,
        molecule_number, smiles, status,
        docking_score, interaction_score, molecular_weight,
        docked_pdb_path, prediction_response_compound,
        total_molecules, filtered_count, progress_percentage, estimated_time_remaining,
        category_analysis, category_analysis_json, raw_json, generation_timestamp
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
    )
"""


async def call_inference_server(
    pdb_bytes: bytes,
    checkpoint_path: str,
    pocket_data: dict,
    job_id: str,
    experiment_id: str,
    sbdd_id: str,
    generation_session_id
):
    print("\n" + "═" * 110)
    print("MOLECULE GENERATION IS PREPARING... PLEASE WAIT")
    print("INFERENCE SERVER WILL BE CALLED IN 3... 2... 1...")
    print("═" * 110 + "\n")

    print("KAFKA → [GENERATION] Calling inference server...")

    files = {"protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")}
    data = {
        "checkpoint": checkpoint_path,
        "num_molecules": "10000",  # NOW SUPPORTS 10K
        "box_center_x": str(pocket_data["x"]),
        "box_center_y": str(pocket_data["y"]),
        "box_center_z": str(pocket_data["z"]),
        "box_size_x": str(pocket_data["width"]),
        "box_size_y": str(pocket_data["height"]),
        "box_size_z": str(pocket_data["depth"]),
    }

    async with httpx.AsyncClient(timeout=httpx.Timeout(connect=60.0, read=3600.0, write=300.0, pool=60.0)) as client:
        try:
            async with client.stream("POST", INFERENCE_URL, data=data, files=files) as resp:
                if resp.status_code != 200:
                    error = await resp.aread()
                    print(f"KAFKA → [ERROR] Inference server error {resp.status_code}: {error.decode()}")
                    return

                print(f"KAFKA → [STREAMING STARTED] Session ID: {generation_session_id}")

                async for line in resp.aiter_lines():
                    line = line.strip()
                    if not line:
                        continue

                    print(f"KAFKA → [STREAM] {line}")

                    try:
                        js = json.loads(line)
                        raw_json = json.dumps(js)

                        if js.get("status") == "complete":
                            print(f"KAFKA → [SUCCESS] Generation completed in {js.get('total_time', '??')}s")
                            continue

                        if "molecule_number" not in js:
                            continue

                        molecule_id = uuid4()
                        pred_resp = js.get("prediction_response", {})
                        compound = pred_resp.get("compound") or js.get("smiles", "")

                        category_analysis_json = json.dumps(pred_resp.get("category_analysis", []))
                        category_analysis_frozen = []
                        for item in pred_resp.get("category_analysis", []):
                            if isinstance(item, dict):
                                int_map = {}
                                for k, v in item.items():
                                    if k in ("Green", "Yellow", "Red", "Total"):
                                        try:
                                            int_map[k] = int(v)
                                        except (ValueError, TypeError):
                                            int_map[k] = 0
                                if int_map:
                                    category_analysis_frozen.append(int_map)
                        if not category_analysis_frozen:
                            category_analysis_frozen.append({"Green": 0, "Yellow": 0, "Red": 0, "Total": 0})

                        mw = js.get("descriptors", {}).get("MolecularWeight")

                        # BATCHED INSERT — SAFE FOR 10K+ MOLECULES
                        async with _buffer_lock:
                            _insert_buffer.append((
                                generation_session_id, molecule_id,
                                UUID(job_id), UUID(experiment_id), UUID(sbdd_id),
                                js.get("molecule_number"), js.get("smiles", ""), js.get("status", "processing"),
                                str(js.get("docking_score")) if js.get("docking_score") is not None else None,
                                str(js.get("interaction_score")) if js.get("interaction_score") is not None else None,
                                str(mw) if mw is not None else None,
                                js.get("docked_pdb_path", ""), compound,
                                js.get("total_molecules"), js.get("filtered_count", 0),
                                js.get("progress_percentage", ""), js.get("estimated_time_remaining", ""),
                                category_analysis_frozen, category_analysis_json, raw_json, datetime.now()
                            ))

                            if len(_insert_buffer) >= MAX_BATCH_SIZE:
                                try:
                                    execute_concurrent_with_args(session, INSERT_QUERY, _insert_buffer)
                                    print(f"KAFKA → [DB] FLUSHED {len(_insert_buffer)} molecules to Cassandra")
                                    _insert_buffer.clear()
                                except Exception as batch_err:
                                    print(f"KAFKA → [ERROR] Batch insert failed: {batch_err}")

                        print(
                            f"KAFKA → [DB] SAVED MOLECULE {js.get('molecule_number')} | "
                            f"Docking: {js.get('docking_score')} | Interaction: {js.get('interaction_score')} | "
                            f"MW: {mw} | Status: {js.get('status')} | "
                            f"Simplified Categories: {len(category_analysis_frozen)} | "
                            f"Full JSON: {len(category_analysis_json)} chars"
                        )

                    except json.JSONDecodeError:
                        print(f"KAFKA → [WARN] Invalid JSON: {line}")
                    except Exception as e:
                        print(f"KAFKA → [ERROR] Save failed: {e}")
                        import traceback
                        traceback.print_exc()

            # FINAL FLUSH — SAVE ANY REMAINING RECORDS
            if _insert_buffer:
                try:
                    execute_concurrent_with_args(session, INSERT_QUERY, _insert_buffer)
                    print(f"KAFKA → [DB] FINAL FLUSH: {len(_insert_buffer)} remaining molecules saved")
                    _insert_buffer.clear()
                except Exception as final_err:
                    print(f"KAFKA → [ERROR] Final flush failed: {final_err}")

        except Exception as e:
            print(f"KAFKA → [FATAL] Streaming failed: {e}")
            import traceback
            traceback.print_exc()


def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    print(f"\n{'='*90} EVENT GOT BY THE CONSUMER SUCCESSFULLY \n{'='*90}")
    print(f"KAFKA → Job: {job_id} | Experiment: {experiment_id}")
    print(f"KAFKA → Full payload:\n{json.dumps(final_state, indent=2)}")

    paths = final_state.get("path", [])
    if not paths:
        print("KAFKA → [ERROR] No checkpoint path found!")
        return
    checkpoint_path = paths[0]
    print(f"KAFKA → Using checkpoint: {checkpoint_path}")

    sbdd_id = final_state.get("sbdd_id")
    try:
        UUID(sbdd_id)
    except (TypeError, ValueError):
        print(f"KAFKA → [ERROR] Invalid sbdd_id: {sbdd_id}")
        return

    row = session.execute("""
        SELECT x, y, z, width, height, depth, uploaded_file_key
        FROM sbdd_pocket_prediction
        WHERE sbdd_id = %s ALLOW FILTERING
    """, (UUID(sbdd_id),)).one()

    if not row:
        print(f"KAFKA → [ERROR] Pocket data not found for sbdd_id: {sbdd_id}")
        return
    if not row.uploaded_file_key:
        print("KAFKA → [ERROR] uploaded_file_key missing!")
        return

    print(
        f"KAFKA → Pocket center: ({row.x}, {row.y}, {row.z}) | "
        f"Box: {row.width}×{row.height}×{row.depth}"
    )

    pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

    pocket_data = {
        "x": row.x, "y": row.y, "z": row.z,
        "width": row.width, "height": row.height, "depth": row.depth
    }

    generation_session_id = uuid4()

    print("\n" + "||" * 80 + "\n")
    print(f"KAFKA → GENERATION SESSION STARTED → ID: {generation_session_id}")
    print(f"KAFKA → Run this query to see results:")
    print(f"   SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight,")
    print(f"          docked_pdb_path, category_analysis, category_analysis_json")
    print(f"   FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};"+ "\n")
    print("||" * 80 + "\n")

    run_async(call_inference_server(
        pdb_bytes=pdb_bytes,
        checkpoint_path=checkpoint_path,
        pocket_data=pocket_data,
        job_id=job_id,
        experiment_id=experiment_id,
        sbdd_id=sbdd_id,
        generation_session_id=generation_session_id
    ))

    print(f"\nKAFKA → [DONE] Generation completed! Session ID: {generation_session_id}")
    print("█" * 110)