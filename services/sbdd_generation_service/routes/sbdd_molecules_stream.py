# api/routes/molecule_stream.py
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
import asyncio
import json
from uuid import UUID
from datetime import datetime
from common.db.cassandra_connector import get_cassandra_session

router = APIRouter()
session = get_cassandra_session()


async def live_molecule_stream(experiment_id: str, sbdd_id: str, job_id: str):
    exp_uuid = UUID(experiment_id)
    sbdd_uuid = UUID(sbdd_id)
    job_uuid = UUID(job_id)

    # Initial connection message
    yield f"data: {json.dumps({'system': 'Connected to live molecule stream...', 'status': 'waiting'})}\n\n"

    last_molecule_num = -1
    announced_start = False

    while True:
        # Detect if generation has started (first molecule appeared)
        if not announced_start:
            first_check = session.execute("""
                SELECT molecule_number FROM sbdd_molecule_generation_data
                WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s
                LIMIT 1
            """, (exp_uuid, sbdd_uuid, job_uuid)).one()

            if first_check:
                yield f"data: {json.dumps({'system': 'MOLECULE GENERATION STARTED AUTOMATICALLY VIA KAFKA', 'type': 'start'})}\n\n"
                announced_start = True

        # Stream new molecules (molecule_number > last seen)
        rows = session.execute("""
            SELECT 
                molecule_number, smiles, docking_score, interaction_score, molecular_weight,
                status, docked_pdb_path, prediction_response_compound as compound,
                category_analysis_json, progress_percentage, total_molecules, filtered_count,
                estimated_time_remaining, generation_timestamp
            FROM sbdd_molecule_generation_data
            WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s AND molecule_number > %s
            ORDER BY molecule_number ASC
            LIMIT 50
        """, (exp_uuid, sbdd_uuid, job_uuid, last_molecule_num))

        has_new = False
        for row in rows:
            has_new = True
            last_molecule_num = row.molecule_number

            # Extract category summary
            overall = next((c for c in row.category_analysis_json if c.get("Category") == "Overall"), {})
            green = overall.get("Green", 0)
            yellow = overall.get("Yellow", 0)
            red = overall.get("Red", 0)

            payload = {
                "molecule": row.molecule_number,
                "smiles": row.smiles,
                "docking_score": row.docking_score,
                "interaction_score": row.interaction_score,
                "mw": round(float(row.molecular_weight), 2) if row.molecular_weight else None,
                "status": row.status,
                "pdb": row.docked_pdb_path,
                "compound": row.compound,
                "category": {"Green": green, "Yellow": yellow, "Red": red},
                "progress": row.progress_percentage,
                "total": row.total_molecules,
                "filtered": row.filtered_count,
                "eta": row.estimated_time_remaining,
                "timestamp": row.generation_timestamp.isoformat() if row.generation_timestamp else None
            }

            yield f"data: {json.dumps(payload)}\n\n"

        # Show live progress even when no new molecule
        if not has_new and announced_start:
            # Get current progress
            prog = session.execute("""
                SELECT progress_percentage, total_molecules, filtered_count, estimated_time_remaining
                FROM sbdd_molecule_generation_data
                WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s
                LIMIT 1
            """, (exp_uuid, sbdd_uuid, job_uuid)).one()

            if prog and prog.progress_percentage:
                yield f"data: {json.dumps({
                    'status': 'waiting',
                    'progress': prog.progress_percentage,
                    'generated': last_molecule_num + 1,
                    'total': prog.total_molecules or '?',
                    'eta': prog.estimated_time_remaining or 'calculating...'
                })}\n\n"

        await asyncio.sleep(1.8)  # Perfect balance: smooth + low CPU


@router.get("/sbdd/molecules/{experiment_id}/{sbdd_id}/{job_id}/stream")
async def stream_molecules_endpoint(
    experiment_id: str,
    sbdd_id: str,
    job_id: str,
    request: Request
):
    async def event_generator():
        async for event in live_molecule_stream(experiment_id, sbdd_id, job_id):
            if await request.is_disconnected():
                print(f"[SSE] Client disconnected: {job_id}")
                break
            yield event

    return StreamingResponse(event_generator(), media_type="text/event-stream")