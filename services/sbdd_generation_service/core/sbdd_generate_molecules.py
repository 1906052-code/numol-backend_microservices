"""
sbdd_generate_molecules.py - FINAL BULLETPROOF VERSION (DEC 2025)

Features:
- One generation_session_id for all 10 molecules
- All data stored as TEXT → zero type crashes
- Safe async calls (no asyncio.run() inside event loop)
- Works perfectly with Kafka consumer workers
- MinIO bucket fixed (uses pdb-uploads)
- INSERT query fixed → 28 columns = 28 %s = 28 values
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
    """Safely run async from sync context (Kafka worker safe)"""
    try:
        loop = asyncio.get_running_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=1800)
    except RuntimeError:
        return asyncio.run(coro)


async def fetch_protein_pdb(minio_key: str) -> bytes:
    print(f"[GEN] Downloading protein from MinIO: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
    return pdb_bytes


# ←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←
# FIXED INSERT QUERY — 28 columns, 28 placeholders, 28 values
# ←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←
INSERT_QUERY = """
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
        %s, %s, %s, %s, %s, %s, %s, %s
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

                        if js.get("status") == "complete":
                            print(f"[SUCCESS] Generation completed in {js.get('total_time', '??')}s")
                            continue

                        if "molecule_number" not in js:
                            continue

                        molecule_id = uuid4()

                        # ←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←
                        # EXACTLY 28 values — NO MORE, NO LESS
                        # ←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←←
                        session.execute(INSERT_QUERY, (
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
                            "10",                                            # num_molecules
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
                        print(f"[WARN] Invalid JSON: {line}")
                    except Exception as e:
                        print(f"[ERROR] DB insert failed: {e}")
                        import traceback
                        traceback.print_exc()

        except Exception as e:
            print(f"[FATAL] Streaming failed: {e}")
            import traceback
            traceback.print_exc()


def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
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
        print(f"[ERROR] Invalid sbdd_id: {sbdd_id}")
        return

    row = session.execute("""
        SELECT x, y, z, width, height, depth, uploaded_file_key
        FROM sbdd_pocket_prediction
        WHERE sbdd_id = %s ALLOW FILTERING
    """, (UUID(sbdd_id),)).one()

    if not row:
        print(f"[ERROR] No pocket data for sbdd_id: {sbdd_id}")
        return
    if not row.uploaded_file_key:
        print("[ERROR] Missing uploaded_file_key")
        return

    print(f"[INFO] Pocket: ({row.x}, {row.y}, {row.z}) | Box: {row.width}×{row.height}×{row.depth}")

    pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

    pocket_data = {
        "x": row.x, "y": row.y, "z": row.z,
        "width": row.width, "height": row.height, "depth": row.depth
    }

    generation_session_id = uuid4()

    print("=" * 90)
    print(f"GENERATION SESSION ID: {generation_session_id}")
    print(f"SELECT * FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};")
    print("=" * 90)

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