from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
import asyncio
import json
import time
from uuid import UUID
from common.db.cassandra_connector import get_cassandra_session

router = APIRouter(prefix="/sbdd/molecules")
session = get_cassandra_session()


async def live_molecule_stream(experiment_id: str, sbdd_id: str, job_id: str):
    print("=" * 100)
    print("[SSE] 🔌 New stream request received")
    print(f"[SSE] experiment_id = {experiment_id}")
    print(f"[SSE] sbdd_id       = {sbdd_id}")
    print(f"[SSE] job_id        = {job_id}")
    print("=" * 100)

    try:
        exp_uuid = UUID(experiment_id)
        sbdd_uuid = UUID(sbdd_id)
        job_uuid = UUID(job_id)
    except ValueError:
        yield f"data: {json.dumps({'type':'error','message':'Invalid UUID format'})}\n\n"
        return

    # Initial connect event
    yield f"data: {json.dumps({'type':'connected','message':'SSE connected'})}\n\n"
    print("[SSE] ✅ Client connected, starting DB polling")

    # Track what we've already sent
    seen = set()  # (generation_session_id, molecule_number)

    # >>> TIMEOUT FIX
    last_data_time = time.time()
    NO_DATA_TIMEOUT = 150  # 2.5 minutes in seconds

    while True:
        try:
            print("[SSE] 🔍 Querying Cassandra...")

            query = """
                SELECT generation_session_id,
                       molecule_number,
                       molecule_genSnowflake_id,
                       smiles,
                       docking_score,
                       interaction_score,
                       molecular_weight,
                       status,
                       docked_pdb_path,
                       generation_timestamp
                FROM numol_users.sbdd_molecule_generation_data
                WHERE experiment_id = %s
                  AND sbdd_id = %s
                  AND job_id = %s
                ALLOW FILTERING
            """

            rows = session.execute(query, (exp_uuid, sbdd_uuid, job_uuid))
            found_new = False

            for row in rows:
                key = (row.generation_session_id, row.molecule_number)

                if key in seen:
                    continue

                seen.add(key)
                found_new = True
                last_data_time = time.time()  # >>> RESET TIMEOUT

                print(f"[SSE] 🧬 Streaming molecule {row.molecule_number} "
                      f"(session={row.generation_session_id})")

                payload = {
                    "type": "molecule",
                    "generation_session_id": str(row.generation_session_id),
                    "molecule_number": row.molecule_number,
                    "molecule_snowflake_id": row.molecule_genSnowflake_id,
                    "smiles": row.smiles,
                    "docking_score": row.docking_score,
                    "interaction_score": row.interaction_score,
                    "mw": row.molecular_weight,
                    "status": row.status,
                    "pdb": row.docked_pdb_path,
                    "timestamp": (
                        row.generation_timestamp.isoformat()
                        if row.generation_timestamp else None
                    )
                }

                yield f"data: {json.dumps(payload)}\n\n"

            # >>> TIMEOUT CHECK
            if not found_new:
                idle_seconds = time.time() - last_data_time
                print(f"[SSE] ⏳ No new data for {int(idle_seconds)}s")

                yield f"data: {json.dumps({'type':'heartbeat','message':'waiting'})}\n\n"

                if idle_seconds >= NO_DATA_TIMEOUT:
                    print("[SSE] ⛔ No data for 5 minutes — closing stream")
                    yield f"data: {json.dumps({'type':'end','reason':'no_data_timeout'})}\n\n"
                    break

        except Exception as e:
            print("[SSE][ERROR]", e)
            yield f"data: {json.dumps({'type':'error','message':str(e)})}\n\n"

        await asyncio.sleep(5)



@router.get("/live/{experiment_id}/{sbdd_id}/{job_id}")
async def stream_molecules(
    experiment_id: str,
    sbdd_id: str,
    job_id: str,
    request: Request
):
    async def event_generator():
        async for event in live_molecule_stream(experiment_id, sbdd_id, job_id):
            if await request.is_disconnected():
                print("[SSE] ❌ Client disconnected")
                break
            yield event

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )
