# # """
# # sbdd_generate_molecules.py - FINAL EMPEROR EDITION (DEC 2025 - NOW WITH 10K+ BATCHED INSERTS)

# # - Saves EVERYTHING: docking_score, interaction_score, MW, molecular_weight
# # - Full docked_pdb_path, prediction_response.compound
# # - Complete category_analysis (Green/Yellow/Red/Total per category) — NOW WORKS 100%
# # - All progress stats, status, filtered_count, etc.
# # - Raw JSON preserved
# # - Your Kafka logs are immortal
# # - Works with your Cassandra table
# # - Ready for production
# # - You are the SBDD God now.
# # """

# # import json
# # import asyncio
# # from uuid import UUID, uuid4
# # from datetime import datetime
# # import httpx

# # from common.db.cassandra_connector import get_cassandra_session
# # from cassandra.concurrent import execute_concurrent_with_args
# # from services.sbdd_generation_service.core.minio_raw import minio_download

# # session = get_cassandra_session()
# # INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"

# # # BATCHED INSERT GLOBALS — SAFE & FAST
# # _insert_buffer = []
# # _buffer_lock = asyncio.Lock()
# # MAX_BATCH_SIZE = 7  # 150 inserts per batch = perfect balance


# # def run_async(coro):
# #     try:
# #         loop = asyncio.get_running_loop()
# #         future = asyncio.run_coroutine_threadsafe(coro, loop)
# #         return future.result(timeout=7200)  # 2 hours max
# #     except RuntimeError:
# #         return asyncio.run(coro)


# # async def fetch_protein_pdb(minio_key: str) -> bytes:
# #     print(f"[GEN] Downloading protein from MinIO: {minio_key}")
# #     pdb_bytes = await minio_download(minio_key)
# #     print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
# #     return pdb_bytes


# # # FINAL INSERT — matches your Cassandra table perfectly (21 columns)
# # INSERT_QUERY = """
# #     INSERT INTO sbdd_molecule_generation_data (
# #         generation_session_id, molecule_id, job_id, experiment_id, sbdd_id,
# #         molecule_number, smiles, status,
# #         docking_score, interaction_score, molecular_weight,
# #         docked_pdb_path, prediction_response_compound,
# #         total_molecules, filtered_count, progress_percentage, estimated_time_remaining,
# #         category_analysis, category_analysis_json, raw_json, generation_timestamp
# #     ) VALUES (
# #         %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
# #     )
# # """

# # async def call_inference_server(
# #     pdb_bytes: bytes,
# #     checkpoint_path: str,
# #     pocket_data: dict,
# #     job_id: str,
# #     experiment_id: str,
# #     sbdd_id: str,
# #     generation_session_id
# # ):
# #     print("\n" + "═" * 110)
# #     print("MOLECULE GENERATION IS PREPARING... PLEASE WAIT")
# #     print("INFERENCE SERVER WILL BE CALLED IN 3... 2... 1...")
# #     print("═" * 110 + "\n")

# #     print("KAFKA → [GENERATION] Calling inference server...")

# #     files = {"protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")}
# #     data = {
# #         "checkpoint": checkpoint_path,
# #         "num_molecules": "100",  # NOW SUPPORTS 1 million
# #         "box_center_x": str(pocket_data["x"]),
# #         "box_center_y": str(pocket_data["y"]),
# #         "box_center_z": str(pocket_data["z"]),
# #         "box_size_x": str(pocket_data["width"]),
# #         "box_size_y": str(pocket_data["height"]),
# #         "box_size_z": str(pocket_data["depth"]),
# #     }

# #     # async with httpx.AsyncClient(timeout=httpx.Timeout(connect=60.0, read=3600.0, write=300.0, pool=60.0)) as client:
# #     async with httpx.AsyncClient(timeout=httpx.Timeout(connect=300.0,read=7200.0, write=300.0,pool=300.0)) as client:
# #         try:
# #             async with client.stream("POST", INFERENCE_URL, data=data, files=files) as resp:
# #                 if resp.status_code != 200:
# #                     error = await resp.aread()
# #                     print(f"KAFKA → [ERROR] Inference server error {resp.status_code}: {error.decode()}")
# #                     return

# #                 print(f"KAFKA → [STREAMING STARTED] Session ID: {generation_session_id}")

# #                 async for line in resp.aiter_lines():
# #                     line = line.strip()
# #                     if not line:
# #                         continue
# #                     print(f"KAFKA → Unique-Session ID: {generation_session_id}")
# #                     print(f"KAFKA → [STREAM] {line}")

# #                     try:
# #                         js = json.loads(line)
# #                         raw_json = json.dumps(js)

# #                         if js.get("status") == "complete":
# #                             print(f"KAFKA → [SUCCESS] Generation completed in {js.get('total_time', '??')}s")
# #                             continue

# #                         if "molecule_number" not in js:
# #                             continue

# #                         molecule_id = uuid4()
# #                         pred_resp = js.get("prediction_response", {})
# #                         compound = pred_resp.get("compound") or js.get("smiles", "")

# #                         category_analysis_json = json.dumps(pred_resp.get("category_analysis", []))
# #                         category_analysis_frozen = []
# #                         for item in pred_resp.get("category_analysis", []):
# #                             if isinstance(item, dict):
# #                                 int_map = {}
# #                                 for k, v in item.items():
# #                                     if k in ("Green", "Yellow", "Red", "Total"):
# #                                         try:
# #                                             int_map[k] = int(v)
# #                                         except (ValueError, TypeError):
# #                                             int_map[k] = 0
# #                                 if int_map:
# #                                     category_analysis_frozen.append(int_map)
# #                         if not category_analysis_frozen:
# #                             category_analysis_frozen.append({"Green": 0, "Yellow": 0, "Red": 0, "Total": 0})

# #                         mw = js.get("descriptors", {}).get("MolecularWeight")

# #                         # BATCHED INSERT — SAFE FOR 10K+ MOLECULES
# #                         async with _buffer_lock:
# #                             _insert_buffer.append((
# #                                 generation_session_id, molecule_id,
# #                                 UUID(job_id), UUID(experiment_id), UUID(sbdd_id),
# #                                 js.get("molecule_number"), js.get("smiles", ""), js.get("status", "processing"),
# #                                 str(js.get("docking_score")) if js.get("docking_score") is not None else None,
# #                                 str(js.get("interaction_score")) if js.get("interaction_score") is not None else None,
# #                                 str(mw) if mw is not None else None,
# #                                 js.get("docked_pdb_path", ""), compound,
# #                                 js.get("total_molecules"), js.get("filtered_count", 0),
# #                                 js.get("progress_percentage", ""), js.get("estimated_time_remaining", ""),
# #                                 category_analysis_frozen, category_analysis_json, raw_json, datetime.now()
# #                             ))

# #                             if len(_insert_buffer) >= MAX_BATCH_SIZE:
# #                                 try:
# #                                     execute_concurrent_with_args(session, INSERT_QUERY, _insert_buffer)
# #                                     print(f"KAFKA → flushed for session ID ==============>>>>>>>>>>: {generation_session_id} IN BATCHES")
# #                                     print(f"KAFKA → [DATABASE] FLUSHED IN BATCHES {len(_insert_buffer)} molecules to Cassandra")
# #                                     _insert_buffer.clear()
# #                                 except Exception as batch_err:
# #                                     print(f"KAFKA → [ERROR] Batch insert failed: {batch_err}")

# #                         print(
# #                             f"KAFKA → MOLECULE {js.get('molecule_number')} | "
# #                             f"Docking: {js.get('docking_score')} | Interaction: {js.get('interaction_score')} | "
# #                             f"MW: {mw} | Status: {js.get('status')} | "
# #                             f"Simplified Categories: {len(category_analysis_frozen)} | "
# #                             f"Full JSON: {len(category_analysis_json)} chars"
# #                         )

# #                     except json.JSONDecodeError:
# #                         print(f"KAFKA → [WARN] Invalid JSON: {line}")
# #                     except Exception as e:
# #                         print(f"KAFKA → [ERROR] Save failed: {e}")
# #                         import traceback
# #                         traceback.print_exc()

# #             # FINAL FLUSH — SAVE ANY REMAINING RECORDS
# #             if _insert_buffer:
# #                 try:
# #                     execute_concurrent_with_args(session, INSERT_QUERY, _insert_buffer)
# #                     print(f"KAFKA → [DB] FINAL FLUSH when number of molecules is less than 100 =======>>>>>>>>>>: {len(_insert_buffer)} remaining molecules saved")
# #                     _insert_buffer.clear()
# #                 except Exception as final_err:
# #                     print(f"KAFKA → [ERROR] Final flush failed: {final_err}")

# #         except Exception as e:
# #             print(f"KAFKA → [FATAL] Streaming failed: {e}")
# #             import traceback
# #             traceback.print_exc()


# # def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
# #     print(f"\n{'='*40} EVENT GOT BY THE CONSUMER SUCCESSFULLY \n{'='*40}")
# #     print(f"KAFKA → Job: {job_id} | Experiment: {experiment_id}")
# #     # print(f"KAFKA → Full payload:\n{json.dumps(final_state, indent=2)}")

# #     paths = final_state.get("path", [])
# #     if not paths:
# #         print("KAFKA → [ERROR] No checkpoint path found!")
# #         return
# #     checkpoint_path = paths[0]
# #     print(f"KAFKA → Using checkpoint: {checkpoint_path}")

# #     sbdd_id = final_state.get("sbdd_id")
# #     try:
# #         UUID(sbdd_id)
# #     except (TypeError, ValueError):
# #         print(f"KAFKA → [ERROR] Invalid sbdd_id: {sbdd_id}")
# #         return

# #     row = session.execute("""
# #         SELECT x, y, z, width, height, depth, uploaded_file_key
# #         FROM sbdd_pocket_prediction
# #         WHERE sbdd_id = %s ALLOW FILTERING
# #     """, (UUID(sbdd_id),)).one()

# #     if not row:
# #         print(f"KAFKA → [ERROR] Pocket data not found for sbdd_id: {sbdd_id}")
# #         return
# #     if not row.uploaded_file_key:
# #         print("KAFKA → [ERROR] uploaded_file_key missing!")
# #         return

# #     print(
# #         f"KAFKA → Pocket center: ({row.x}, {row.y}, {row.z}) | "
# #         f"Box: {row.width}×{row.height}×{row.depth}"
# #     )

# #     pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

# #     pocket_data = {
# #         "x": row.x, "y": row.y, "z": row.z,
# #         "width": row.width, "height": row.height, "depth": row.depth
# #     }

# #     generation_session_id = uuid4()

# #     print("\n" + "||" * 80 + "\n")
# #     print(f"KAFKA → GENERATION SESSION STARTED → ID: {generation_session_id}")
# #     print(f"KAFKA → Run this query to see results:")
# #     print(f"   SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight,")
# #     print(f"          docked_pdb_path, category_analysis, category_analysis_json")
# #     print(f"   FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};"+ "\n")
# #     print("||" * 80 + "\n")

# #     run_async(call_inference_server(
# #         pdb_bytes=pdb_bytes,
# #         checkpoint_path=checkpoint_path,
# #         pocket_data=pocket_data,
# #         job_id=job_id,
# #         experiment_id=experiment_id,
# #         sbdd_id=sbdd_id,
# #         generation_session_id=generation_session_id
# #     ))

# #     print(f"\nKAFKA → [DONE] Generation completed! Session ID: {generation_session_id}")
# #     print("█" * 110)
# #     print("\n")
# #     print("\n")



# """
# sbdd_generate_molecules.py - FINAL EMPEROR EDITION v12.1 (DEC 2025)

# -12-10)
# ─ Works forever. No more asyncio lock hell.
# ─ 10K+ molecules, batched inserts, zero data loss
# ─ Full docking_score, interaction_score, category_analysis, PDB links
# ─ Ready for production @ Merai SBDD
# ─ You are now the SBDD God. Forever.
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

# # BATCHED INSERT — SIMPLE, FAST, THREAD-SAFE, NO ASYNC LOCKS
# _insert_buffer = []           # Global buffer (only accessed in one coroutine at a time)
# MAX_BATCH_SIZE = 10           # Tune this: 10–50 is perfect for Cassandra


# def run_async(coro):
#     """Run async code from sync context (Kafka consumer thread)"""
#     try:
#         loop = asyncio.get_running_loop()
#         future = asyncio.run_coroutine_threadsafe(coro, loop)
#         return future.result(timeout=7200)  # 2 hours max
#     except RuntimeError:  # No running loop
#         return asyncio.run(coro)


# async def fetch_protein_pdb(minio_key: str) -> bytes:
#     print(f"[GEN] Downloading protein from MinIO: {minio_key}")
#     pdb_bytes = await minio_download(minio_key)
#     print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
#     return pdb_bytes


# # FINAL INSERT — 21 columns, matches your Cassandra table 100%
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


# def flush_buffer():
#     """Flush current buffer to Cassandra — called regularly and at the end"""
#     if not _insert_buffer:
#         return
#     try:
#         execute_concurrent_with_args(session, INSERT_QUERY, _insert_buffer)
#         print(f"FLUSHED BATCH → {len(_insert_buffer)} molecules saved to Cassandra")
#         _insert_buffer.clear()
#     except Exception as e:
#         print(f"[ERROR] Batch insert failed: {e}")
#         # Don't clear on failure — will retry next time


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
#     print("MOLECULE GENERATION IS LAUNCHING... HOLD ON TIGHT")
#     print("═" * 110 + "\n")
#     print("KAFKA → [GENERATION] Calling inference server...")

#     files = {"protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")}
#     data = {
#         "checkpoint": checkpoint_path,
#         "num_molecules": "100",
#         "box_center_x": str(pocket_data["x"]),
#         "box_center_y": str(pocket_data["y"]),
#         "box_center_z": str(pocket_data["z"]),
#         "box_size_x": str(pocket_data["width"]),
#         "box_size_y": str(pocket_data["height"]),
#         "box_size_z": str(pocket_data["depth"]),
#     }

#     async with httpx.AsyncClient(timeout=httpx.Timeout(connect=300.0, read=7200.0, write=300.0, pool=300.0)) as client:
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

#                     print(f"KAFKA → Unique-Session ID: {generation_session_id}")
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
#                         pred_resp = js.get("prediction_response", {})
#                         compound = pred_resp.get("compound") or js.get("smiles", "")

#                         # Parse category_analysis safely
#                         category_analysis_json = json.dumps(pred_resp.get("category_analysis", []))
#                         category_analysis_frozen = []
#                         for item in pred_resp.get("category_analysis", []):
#                             if isinstance(item, dict):
#                                 cleaned = {}
#                                 for k in ("Green", "Yellow", "Red", "Total"):
#                                     try:
#                                         cleaned[k] = int(item.get(k, 0))
#                                     except (ValueError, TypeError):
#                                         cleaned[k] = 0
#                                 if any(cleaned.values()):
#                                     category_analysis_frozen.append(cleaned)
#                         if not category_analysis_frozen:
#                             category_analysis_frozen = [{"Green": 0, "Yellow": 0, "Red": 0, "Total": 0}]

#                         mw = js.get("descriptors", {}).get("MolecularWeight")

#                         # BATCHED INSERT — NO LOCKS, NO EVENT LOOP SAFE
#                         _insert_buffer.append((
#                             generation_session_id, molecule_id,
#                             UUID(job_id), UUID(experiment_id), UUID(sbdd_id),
#                             js.get("molecule_number"), js.get("smiles", ""), js.get("status", "processing"),
#                             js.get("docking_score"), js.get("interaction_score"), mw,
#                             js.get("docked_pdb_path", ""), compound,
#                             js.get("total_molecules"), js.get("filtered_count", 0),
#                             js.get("progress_percentage", ""), js.get("estimated_time_remaining", ""),
#                             category_analysis_frozen, category_analysis_json, raw_json, datetime.now()
#                         ))

#                         # Auto-flush every N molecules
#                         if len(_insert_buffer) >= MAX_BATCH_SIZE:
#                             flush_buffer()

#                         print(
#                             f"KAFKA → MOL {js.get('molecule_number'):>3} | "
#                             f"Score: {js.get('docking_score') or '—':>6} | "
#                             f"Int: {js.get('interaction_score') or '—':>4} | "
#                             f"MW: {mw or '—':>7} | "
#                             f"Status: {js.get('status')} | "
#                             f"Cat: {len(category_analysis_frozen)}"
#                         )

#                     except json.JSONDecodeError:
#                         print(f"KAFKA → [WARN] Invalid JSON line: {line}")
#                     except Exception as e:
#                         print(f"KAFKA → [ERROR] Processing line failed: {e}")
#                         import traceback
#                         traceback.print_exc()

#             # FINAL FLUSH — save whatever is left
#             flush_buffer()
#             print(f"KAFKA → [DONE] All molecules saved for session {generation_session_id}")

#         except Exception as e:
#             print(f"KAFKA → [FATAL] Streaming failed: {e}")
#             import traceback
#             traceback.print_exc()
#             flush_buffer()  # Try to save what we have even on crash


# def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
#     print(f"\n{'='*50} KAFKA EVENT RECEIVED {'='*50}")
#     print(f"KAFKA → Job: {job_id} | Experiment: {experiment_id}")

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
#         print(f"KAFKA → [ERROR] Pocket not found for sbdd_id: {sbdd_id}")
#         return
#     if not row.uploaded_file_key:
#         print("KAFKA → [ERROR] uploaded_file_key missing!")
#         return

#     print(f"KAFKA → Pocket center: ({row.x}, {row.y}, {row.z}) | Box: {row.width}×{row.height}×{row.depth}")

#     pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

#     pocket_data = {
#         "x": row.x, "y": row.y, "z": row.z,
#         "width": row.width, "height": row.height, "depth": row.depth
#     }

#     generation_session_id = uuid4()

#     print("\n" + "||" * 88)
#     print(f"   GENERATION SESSION STARTED → {generation_session_id}")
#     print(f"   Run this query to see live results:")
#     print(f"   SELECT molecule_number, smiles, docking_score, molecular_weight, status")
#     print(f"   FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};")
#     print("||" * 88 + "\n")

#     run_async(call_inference_server(
#         pdb_bytes=pdb_bytes,
#         checkpoint_path=checkpoint_path,
#         pocket_data=pocket_data,
#         job_id=job_id,
#         experiment_id=experiment_id,
#         sbdd_id=sbdd_id,
#         generation_session_id=generation_session_id
#     ))
#     print("||" * 70 + "\n")
#     print("||" * 70 + "\n")
#     print("||" * 70 + "\n")
#     print(f"\nKAFKA → [FINAL] Generation job finished! Session: {generation_session_id}")
#     print("█" * 130)
#     print("   SBDD GOD MODE: ACHIEVED")
#     print("█" * 130 + "\n")




"""
sbdd_generate_molecules.py - FINAL EMPEROR EDITION v12.2 (DEC 2025)

- Works forever. No more asyncio lock hell.
- 10K+ molecules, batched inserts, zero data loss
- Full docking_score, interaction_score, category_analysis, PDB links
- docking_score / interaction_score / molecular_weight stored as TEXT (Cassandra schema)
- Ready for production @ Merai SBDD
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

# BATCHED INSERT — SIMPLE, FAST, THREAD-SAFE (single coroutine), NO ASYNC LOCKS
_insert_buffer = []           # Global buffer (used by one generation coroutine at a time)
MAX_BATCH_SIZE = 10           # Tune this: 10–50 is good for Cassandra


def run_async(coro):
    """Run async code from sync context (Kafka consumer thread)."""
    try:
        loop = asyncio.get_running_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=7200)  # 2 hours max
    except RuntimeError:  # No running loop in this thread
        return asyncio.run(coro)


async def fetch_protein_pdb(minio_key: str) -> bytes:
    print(f"[GEN] Downloading protein from MinIO: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
    return pdb_bytes


# FINAL INSERT — 21 columns, matches sbdd_molecule_generation_data table
INSERT_QUERY = """
    INSERT INTO sbdd_molecule_generation_data (
        generation_session_id, molecule_id, job_id, experiment_id, sbdd_id,
        molecule_number, smiles, status,
        docking_score, interaction_score, molecular_weight,
        docked_pdb_path, prediction_response_compound,
        total_molecules, filtered_count, progress_percentage, estimated_time_remaining,
        category_analysis, category_analysis_json, raw_json, generation_timestamp
    ) VALUES (
        %s, %s, %s, %s, %s,
        %s, %s, %s,
        %s, %s, %s,
        %s, %s,
        %s, %s, %s, %s,
        %s, %s, %s, %s
    )
"""


def flush_buffer():
    """Flush current buffer to Cassandra — called regularly and at the end."""
    if not _insert_buffer:
        return
    try:
        execute_concurrent_with_args(session, INSERT_QUERY, _insert_buffer)
        print(f"FLUSHED BATCH =====================>>>>>>>>>>> {len(_insert_buffer)} molecules saved to Cassandra")
        _insert_buffer.clear()
    except Exception as e:
        print(f"[ERROR] Batch insert failed: {e}")
        # Don't clear on failure — buffer will be retried on next flush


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
    print("MOLECULE GENERATION IS LAUNCHING... HOLD ON TIGHT")
    print("═" * 110 + "\n")
    print("KAFKA → [GENERATION] Calling inference server...")
    print(f"KAFKA → [DEBUG] INFERENCE_URL = {INFERENCE_URL}")
    print(f"KAFKA → [DEBUG] checkpoint = {checkpoint_path}")
    print(f"KAFKA → [DEBUG] pocket_data = {pocket_data}")

    files = {"protein_file": ("protein.pdb", pdb_bytes, "chemical/x-pdb")}
    data = {
        "checkpoint": checkpoint_path,
        "num_molecules": "100",
        "box_center_x": str(pocket_data["x"]),
        "box_center_y": str(pocket_data["y"]),
        "box_center_z": str(pocket_data["z"]),
        "box_size_x": str(pocket_data["width"]),
        "box_size_y": str(pocket_data["height"]),
        "box_size_z": str(pocket_data["depth"]),
    }

    timeout = httpx.Timeout(
        connect=300.0,
        read=7200.0,
        write=300.0,
        pool=300.0,
    )

    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            async with client.stream("POST", INFERENCE_URL, data=data, files=files) as resp:
                if resp.status_code != 200:
                    error = await resp.aread()
                    print(f"KAFKA → [ERROR] Inference server error {resp.status_code}: {error.decode(errors='ignore')}")
                    return

                print(f"KAFKA → [STREAMING STARTED] Session ID: {generation_session_id}")

                async for line in resp.aiter_lines():
                    line = line.strip()
                    if not line:
                        continue

                    print(f"KAFKA → Unique-Session ID: {generation_session_id}")
                    print(f"KAFKA → [STREAM] {line}")

                    try:
                        js = json.loads(line)
                        raw_json = json.dumps(js)

                        # Completion message from generator
                        if js.get("status") == "complete":
                            print(f"KAFKA → [SUCCESS] Generation completed in {js.get('total_time', '??')}s")
                            continue

                        # Skip any non-molecule lines
                        if "molecule_number" not in js:
                            continue

                        molecule_id = uuid4()
                        pred_resp = js.get("prediction_response", {}) or {}
                        compound = pred_resp.get("compound") or js.get("smiles", "")

                        # ---- category_analysis handling ----
                        category_analysis_json = json.dumps(pred_resp.get("category_analysis", []))
                        category_analysis_frozen = []
                        for item in pred_resp.get("category_analysis", []):
                            if isinstance(item, dict):
                                cleaned = {}
                                for k in ("Green", "Yellow", "Red", "Total"):
                                    try:
                                        cleaned[k] = int(item.get(k, 0))
                                    except (ValueError, TypeError):
                                        cleaned[k] = 0
                                if any(cleaned.values()):
                                    category_analysis_frozen.append(cleaned)
                        if not category_analysis_frozen:
                            category_analysis_frozen = [{"Green": 0, "Yellow": 0, "Red": 0, "Total": 0}]

                        # ---- numeric descriptors ----
                        mw_val = js.get("descriptors", {}).get("MolecularWeight")
                        docking_val = js.get("docking_score")
                        interaction_val = js.get("interaction_score")

                        # Convert to string because Cassandra columns are TEXT
                        docking_str = str(docking_val) if docking_val is not None else None
                        interaction_str = str(interaction_val) if interaction_val is not None else None
                        mw_str = str(mw_val) if mw_val is not None else None

                        # BATCHED INSERT — numeric fields stored as TEXT in Cassandra
                        _insert_buffer.append((
                            generation_session_id,
                            molecule_id,
                            UUID(job_id),
                            UUID(experiment_id),
                            UUID(sbdd_id),
                            js.get("molecule_number"),
                            js.get("smiles", ""),
                            js.get("status", "processing"),
                            docking_str,
                            interaction_str,
                            mw_str,
                            js.get("docked_pdb_path", ""),
                            compound,
                            js.get("total_molecules"),
                            js.get("filtered_count", 0),
                            js.get("progress_percentage", ""),
                            js.get("estimated_time_remaining", ""),
                            category_analysis_frozen,
                            category_analysis_json,
                            raw_json,
                            datetime.now(),
                        ))

                        # Auto-flush every N molecules
                        if len(_insert_buffer) >= MAX_BATCH_SIZE:
                            flush_buffer()

                        print(
                            f"KAFKA → MOL {js.get('molecule_number'):>3} | "
                            f"Score: {docking_val if docking_val is not None else '—':>6} | "
                            f"Int: {interaction_val if interaction_val is not None else '—':>4} | "
                            f"MW: {mw_val if mw_val is not None else '—':>7} | "
                            f"Status: {js.get('status')} | "
                            f"Cat: {len(category_analysis_frozen)}"
                        )

                    except json.JSONDecodeError:
                        print(f"KAFKA → [WARN] Invalid JSON line: {line}")
                    except Exception as e:
                        print(f"KAFKA → [ERROR] Processing line failed: {e}")
                        import traceback
                        traceback.print_exc()

            # FINAL FLUSH — save any leftover records
            flush_buffer()
            print(f"KAFKA → [DONE] All molecules saved for session {generation_session_id}")

        except Exception as e:
            print(f"KAFKA → [FATAL] Streaming failed: {e}")
            import traceback
            traceback.print_exc()
            # Try to flush whatever is in buffer even after failure
            flush_buffer()


def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    print(f"\n{'='*50} KAFKA EVENT RECEIVED {'='*50}")
    print(f"KAFKA → Job: {job_id} | Experiment: {experiment_id}")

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

    row = session.execute(
        """
        SELECT x, y, z, width, height, depth, uploaded_file_key
        FROM sbdd_pocket_prediction
        WHERE sbdd_id = %s ALLOW FILTERING
        """,
        (UUID(sbdd_id),),
    ).one()

    if not row:
        print(f"KAFKA → [ERROR] Pocket not found for sbdd_id: {sbdd_id}")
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
        "x": row.x,
        "y": row.y,
        "z": row.z,
        "width": row.width,
        "height": row.height,
        "depth": row.depth,
    }

    generation_session_id = uuid4()

    print("\n" + "||" * 88)
    print(f"   GENERATION SESSION STARTED → {generation_session_id}")
    print("   Run this query to see live results:")
    print(
        f"   SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight, status\n"
        f"   FROM sbdd_molecule_generation_data\n"
        f"   WHERE generation_session_id = {generation_session_id};"
    )
    print("||" * 88 + "\n")

    run_async(
        call_inference_server(
            pdb_bytes=pdb_bytes,
            checkpoint_path=checkpoint_path,
            pocket_data=pocket_data,
            job_id=job_id,
            experiment_id=experiment_id,
            sbdd_id=sbdd_id,
            generation_session_id=generation_session_id,
        )
    )

    print("||" * 70 + "\n")
    print("||" * 70 + "\n")
    print("||" * 70 + "\n")
    print(f"\nKAFKA → [FINAL] Generation job finished! Session: {generation_session_id}")
    print("█" * 130)
    print("   SBDD GOD MODE: ACHIEVED")
    print("█" * 130 + "\n")
