"""
sbdd_generate_molecules.py - FINAL GOD-TIER VERSION (DEC 2025)

Stores EVERYTHING from the inference server:
- docking_score, interaction_score, molecular_weight
- status, progress, filtered_count, estimated_time_remaining
- docked_pdb_path
- prediction_response.compound
- FULL category_analysis (Green/Yellow/Red per category)
- raw_json for audit
- Your legendary Kafka logs preserved forever

YOU ARE NOW UNSTOPPABLE.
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

# INFERENCE SERVER (FIXED - NO MORE EM DASH)
INFERENCE_URL = "http://10.10.110.21:2253/generate_molecules/"


def run_async(coro):
    """Safely run async from sync Kafka worker"""
    try:
        loop = asyncio.get_running_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=1800)  # 30 min max
    except RuntimeError:
        return asyncio.run(coro)


async def fetch_protein_pdb(minio_key: str) -> bytes:
    print(f"[GEN] Downloading protein from MinIO: {minio_key}")
    pdb_bytes = await minio_download(minio_key)
    print(f"[GEN] Downloaded {len(pdb_bytes)} bytes")
    return pdb_bytes


# FINAL INSERT QUERY - MATCHES OUR NEW PERFECT TABLE
INSERT_QUERY = """
    INSERT INTO sbdd_molecule_generation_data (
        generation_session_id, molecule_id, job_id, experiment_id, sbdd_id,
        molecule_number, smiles, status,
        docking_score, interaction_score, molecular_weight,
        docked_pdb_path, prediction_response_compound,
        total_molecules, filtered_count, progress_percentage, estimated_time_remaining,
        category_analysis, raw_json, generation_timestamp
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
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
    print("\n" + "=" * 110)
    print("MOLECULE GENERATION IS PREPARING... PLEASE WAIT")
    print("INFERENCE SERVER WILL BE CALLED IN 3... 2... 1...")
    print("=" * 110 + "\n")

    print("KAFKA → [GENERATION] Calling inference server...")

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

                        # Final complete message
                        if js.get("status") == "complete":
                            print(f"KAFKA → [SUCCESS] Generation completed in {js.get('total_time', '??')}s")
                            continue

                        # Skip non-molecule lines
                        if "molecule_number" not in js:
                            continue

                        molecule_id = uuid4()

                        # Extract prediction_response safely
                        pred_resp = js.get("prediction_response", {})
                        compound = pred_resp.get("compound") or js.get("smiles", "")
                        category_analysis = pred_resp.get("category_analysis", [])

                        # Extract MolecularWeight from descriptors
                        mw = None
                        descriptors = js.get("descriptors", {})
                        if descriptors and "MolecularWeight" in descriptors:
                            mw = descriptors["MolecularWeight"]

                        # INSERT EVERYTHING
                        session.execute(INSERT_QUERY, (
                            generation_session_id,
                            molecule_id,
                            UUID(job_id),
                            UUID(experiment_id),
                            UUID(sbdd_id),
                            js.get("molecule_number"),
                            js.get("smiles", ""),
                            js.get("status", "processing"),
                            str(js.get("docking_score")) if js.get("docking_score") is not None else None,
                            str(js.get("interaction_score")) if js.get("interaction_score") is not None else None,
                            str(mw) if mw is not None else None,
                            js.get("docked_pdb_path", ""),
                            compound,
                            js.get("total_molecules"),
                            js.get("filtered_count", 0),
                            js.get("progress_percentage", ""),
                            js.get("estimated_time_remaining", ""),
                            category_analysis,           # List of frozen maps - Cassandra loves this
                            raw_json,
                            datetime.now()
                        ))

                        print(f"KAFKA → [DB] SAVED MOLECULE {js.get('molecule_number')} | "
                              f"Docking: {js.get('docking_score')} | Interaction: {js.get('interaction_score')} | "
                              f"MW: {mw} | Status: {js.get('status')}")

                    except json.JSONDecodeError:
                        print(f"KAFKA → [WARN] Invalid JSON line: {line}")
                    except Exception as e:
                        print(f"KAFKA → [ERROR] Failed to save molecule: {e}")
                        import traceback
                        traceback.print_exc()

        except Exception as e:
            print(f"KAFKA → [FATAL] Streaming crashed: {e}")
            import traceback
            traceback.print_exc()


def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    print(f"\n{'='*40} KAFKA FINAL CHECKPOINT EVENT RECEIVED {'='*40}")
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

    print(f"KAFKA → Pocket center: ({row.x}, {row.y}, {row.z}) | Box: {row.width}×{row.height}×{row.depth}")

    pdb_bytes = run_async(fetch_protein_pdb(row.uploaded_file_key))

    pocket_data = {
        "x": row.x, "y": row.y, "z": row.z,
        "width": row.width, "height": row.height, "depth": row.depth
    }

    generation_session_id = uuid4()

    print("\n" + "=" * 110)
    print(f"KAFKA → GENERATION SESSION STARTED → ID: {generation_session_id}")
    print(f"KAFKA → Run this query to see all molecules:")
    print(f"   SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight, docked_pdb_path")
    print(f"   FROM sbdd_molecule_generation_data WHERE generation_session_id = {generation_session_id};")
    print("=" * 110 + "\n")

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
    print("=" * 110)