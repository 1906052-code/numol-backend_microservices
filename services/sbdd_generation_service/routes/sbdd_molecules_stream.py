"""
sbdd_molecule_stream_router.py

Complete router for live molecule generation streaming and status checking.
Used by frontend for:
- Real-time molecule updates via SSE
- "Waiting → Countdown → BOOM!" experience via /status polling

All queries use experiment_id + sbdd_id + job_id for optimal performance.
"""

from fastapi import APIRouter, Request, HTTPException
from fastapi.responses import StreamingResponse
import asyncio
import json
from uuid import UUID
from common.db.cassandra_connector import get_cassandra_session

# Router with consistent prefix
router = APIRouter(
    prefix="/sbdd/molecules",
    tags=["SBDD Molecule Streaming"]
)

session = get_cassandra_session()


# ============================================================
# LIVE MOLECULE STREAM GENERATOR
# ============================================================
async def live_molecule_stream(experiment_id: str, sbdd_id: str, job_id: str):
    """Yields SSE events for new molecules as they appear in Cassandra."""
    try:
        exp_uuid = UUID(experiment_id)
        sbdd_uuid = UUID(sbdd_id)
        job_uuid = UUID(job_id)
    except ValueError:
        yield "data: " + json.dumps({"error": "Invalid UUID format"}) + "\n\n"
        return

    # Connection established
    yield "data: " + json.dumps({
        "system": "Connected to live molecule stream...",
        "status": "waiting"
    }) + "\n\n"

    last_molecule_num = -1

    while True:
        try:
            # Query new molecules only (efficient, no ORDER BY needed)
            query_stream = """
                SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight,
                       status, docked_pdb_path, prediction_response_compound AS compound,
                       category_analysis_json, progress_percentage, total_molecules, filtered_count,
                       estimated_time_remaining, generation_timestamp
                FROM numol_users.sbdd_molecule_generation_data
                WHERE experiment_id = %s 
                  AND sbdd_id = %s 
                  AND job_id = %s 
                  AND molecule_number > %s
                LIMIT 50
                ALLOW FILTERING
            """

            rows = session.execute(query_stream, (exp_uuid, sbdd_uuid, job_uuid, last_molecule_num))

            has_new = False

            for row in rows:
                has_new = True

                # Send start event on first molecule
                if last_molecule_num == -1:
                    yield "data: " + json.dumps({
                        "system": "Molecule generation started (live stream active)",
                        "type": "start"
                    }) + "\n\n"

                last_molecule_num = row.molecule_number

                # Parse category analysis
                try:
                    categories = json.loads(row.category_analysis_json) if row.category_analysis_json else []
                except (json.JSONDecodeError, TypeError):
                    categories = []

                overall = next((c for c in categories if c.get("Category") == "Overall"), {})

                payload = {
                    "type": "molecule",
                    "molecule": row.molecule_number,
                    "smiles": row.smiles or "",
                    "docking_score": float(row.docking_score) if row.docking_score is not None else None,
                    "interaction_score": float(row.interaction_score) if row.interaction_score is not None else None,
                    "mw": float(row.molecular_weight) if row.molecular_weight is not None else None,
                    "status": row.status or "processing",
                    "pdb": row.docked_pdb_path or "",
                    "compound": row.compound or "",
                    "category": {
                        "Green": overall.get("Green", 0),
                        "Yellow": overall.get("Yellow", 0),
                        "Red": overall.get("Red", 0),
                    },
                    "progress": row.progress_percentage or "0%",
                    "total": row.total_molecules or 0,
                    "filtered": row.filtered_count or 0,
                    "eta": row.estimated_time_remaining or "calculating...",
                    "timestamp": row.generation_timestamp.isoformat() if row.generation_timestamp else None
                }

                yield "data: " + json.dumps(payload) + "\n\n"

            # Send heartbeat if waiting for more
            if not has_new and last_molecule_num >= 0:
                prog_query = """
                    SELECT progress_percentage, total_molecules, filtered_count, estimated_time_remaining
                    FROM numol_users.sbdd_molecule_generation_data
                    WHERE experiment_id = %s 
                      AND sbdd_id = %s 
                      AND job_id = %s
                    LIMIT 1
                    ALLOW FILTERING
                """
                prog = session.execute(prog_query, (exp_uuid, sbdd_uuid, job_uuid)).one()

                if prog:
                    heartbeat = {
                        "type": "heartbeat",
                        "status": "waiting",
                        "progress": prog.progress_percentage or "0%",
                        "generated": last_molecule_num + 1,
                        "total": prog.total_molecules or "?",
                        "eta": prog.estimated_time_remaining or "calculating..."
                    }
                    yield "data: " + json.dumps(heartbeat) + "\n\n"

        except Exception as e:
            print(f"[ERROR] Stream query failed: {e}")
            yield "data: " + json.dumps({"error": "Temporary database error, retrying..."}) + "\n\n"

        await asyncio.sleep(1.8)


# ============================================================
# ENDPOINT: Live Stream (SSE)
# ============================================================
@router.get("/{experiment_id}/{sbdd_id}/{job_id}/stream")
async def stream_molecules_endpoint(
    experiment_id: str,
    sbdd_id: str,
    job_id: str,
    request: Request
):
    async def event_generator():
        try:
            async for event in live_molecule_stream(experiment_id, sbdd_id, job_id):
                if await request.is_disconnected():
                    print(f"[SSE] Client disconnected: job={job_id}")
                    break
                yield event
        except Exception as e:
            print(f"[SSE] Fatal stream error for job {job_id}: {e}")
            yield "data: " + json.dumps({"error": "Stream interrupted"}) + "\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )


# ============================================================
# ENDPOINT: Status Check (for frontend countdown)
# ============================================================
@router.get("/{experiment_id}/{sbdd_id}/{job_id}/status")
async def get_generation_status(
    experiment_id: str,
    sbdd_id: str,
    job_id: str
):
    try:
        exp_uuid = UUID(experiment_id)
        sbdd_uuid = UUID(sbdd_id)
        job_uuid = UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid UUID format")

    try:
        query = """
            SELECT COUNT(*) AS count
            FROM numol_users.sbdd_molecule_generation_data
            WHERE experiment_id = %s 
              AND sbdd_id = %s 
              AND job_id = %s
            LIMIT 1
        """
        row = session.execute(query, (exp_uuid, sbdd_uuid, job_uuid)).one()
        has_data = row.count > 0 if row else False
    except Exception as e:
        print(f"[ERROR] Status query failed: {e}")
        raise HTTPException(status_code=500, detail="Database query error")

    return {
        "generation_started": has_data,
        "status": "running" if has_data else "pending",
        "message": (
            "The AI is currently generating novel molecules in the binding pocket. Please wait..."
            if not has_data
            else "Molecules detected! Live stream starting now..."
        )
    }