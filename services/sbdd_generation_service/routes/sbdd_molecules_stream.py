"""
sbdd_molecule_stream_router.py

Live streaming of generated molecules via Server-Sent Events (SSE).
Supports real-time updates as molecules are generated and inserted into Cassandra.

Features:
- Live polling for new molecules
- Progress heartbeats when idle
- Proper reconnection support (resumes from last seen molecule)
- Optional: /status endpoint for frontend waiting/countdown logic
"""

from fastapi import APIRouter, Request, HTTPException
from fastapi.responses import StreamingResponse
import asyncio
import json
from uuid import UUID
from common.db.cassandra_connector import get_cassandra_session

router = APIRouter(prefix="/sbdd/molecules", tags=["SBDD Molecule Streaming"])
session = get_cassandra_session()


async def live_molecule_stream(experiment_id: str, sbdd_id: str, job_id: str):
    """
    Generator that yields Server-Sent Events for new molecules.
    Polls Cassandra every ~1.8 seconds for new rows with molecule_number > last seen.
    """
    try:
        exp_uuid = UUID(experiment_id)
        sbdd_uuid = UUID(sbdd_id)
        job_uuid = UUID(job_id)
    except ValueError as e:
        yield "data: " + json.dumps({"error": "Invalid UUID format"}) + "\n\n"
        return

    # Initial connection message
    yield "data: " + json.dumps({
        "system": "Connected to live molecule stream...",
        "status": "waiting"
    }) + "\n\n"

    last_molecule_num = -1  # Tracks the highest molecule_number sent to this client

    while True:
        # Query for new molecules strictly greater than last seen
        query_stream = """
            SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight,
                   status, docked_pdb_path, prediction_response_compound AS compound,
                   category_analysis_json, progress_percentage, total_molecules, filtered_count,
                   estimated_time_remaining, generation_timestamp
            FROM sbdd_molecule_generation_data
            WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s AND molecule_number > %s
            ORDER BY molecule_number ASC
            LIMIT 50
            ALLOW FILTERING
        """

        rows = session.execute(query_stream, (exp_uuid, sbdd_uuid, job_uuid, last_molecule_num))

        has_new = False

        for row in rows:
            has_new = True

            # Send "start" event only on the very first molecule ever seen by this client
            if last_molecule_num == -1:
                yield "data: " + json.dumps({
                    "system": "Molecule generation started (live stream active)",
                    "type": "start"
                }) + "\n\n"

            last_molecule_num = row.molecule_number

            # Safely parse category_analysis_json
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

        # Send heartbeat if no new molecules but generation has started
        if not has_new and last_molecule_num >= 0:
            query_progress = """
                SELECT progress_percentage, total_molecules, filtered_count, estimated_time_remaining
                FROM sbdd_molecule_generation_data
                WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s
                LIMIT 1
                ALLOW FILTERING
            """
            prog = session.execute(query_progress, (exp_uuid, sbdd_uuid, job_uuid)).one()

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

        # Sleep to avoid hammering Cassandra
        await asyncio.sleep(1.8)


# ========================================
# SSE Endpoint: Live Stream
# ========================================
@router.get("/{experiment_id}/{sbdd_id}/{job_id}/stream")
async def stream_molecules_endpoint(
    experiment_id: str,
    sbdd_id: str,
    job_id: str,
    request: Request
):
    """
    Server-Sent Events endpoint for live molecule generation.
    Clients connect here to receive real-time updates.
    """
    async def event_generator():
        try:
            async for event in live_molecule_stream(experiment_id, sbdd_id, job_id):
                if await request.is_disconnected():
                    print(f"[SSE] Client disconnected: job={job_id}")
                    break
                yield event
        except Exception as e:
            print(f"[SSE] Error in stream for job {job_id}: {e}")
            yield "data: " + json.dumps({"error": "Stream error occurred"}) + "\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable proxy buffering (important for Nginx)
        }
    )


# ========================================
# Status Endpoint: For frontend countdown
# ========================================
@router.get("/{experiment_id}/{sbdd_id}/{job_id}/status")
async def get_generation_status(experiment_id: str, sbdd_id: str, job_id: str):
    """
    Lightweight endpoint used by frontend to check if molecule generation has begun.
    Returns whether any molecule data exists for this job.
    Used for showing "in progress" → countdown → BOOM! flow.
    """
    try:
        exp_uuid = UUID(experiment_id)
        sbdd_uuid = UUID(sbdd_id)
        job_uuid = UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid UUID format")

    query = """
        SELECT COUNT(*) AS count
        FROM sbdd_molecule_generation_data
        WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s
        LIMIT 1
    """
    row = session.execute(query, (exp_uuid, sbdd_uuid, job_uuid)).one()

    has_data = (row.count > 0) if row else False

    return {
        "generation_started": has_data,
        "status": "running" if has_data else "pending",
        "message": "Molecule generation in progress. The AI is designing compounds..." if not has_data
                  else "Live streaming active!"
    }