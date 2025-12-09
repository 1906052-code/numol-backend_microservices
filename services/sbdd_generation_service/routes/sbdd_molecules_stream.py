from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
import asyncio
import json
from uuid import UUID
from common.db.cassandra_connector import get_cassandra_session

router = APIRouter()
session = get_cassandra_session()


async def live_molecule_stream(experiment_id: str, sbdd_id: str, job_id: str):
    exp_uuid = UUID(experiment_id)
    sbdd_uuid = UUID(sbdd_id)
    job_uuid = UUID(job_id)

    # Initial welcome event
    yield (
        "data: "
        + json.dumps({
            "system": "Connected to live molecule stream...",
            "status": "waiting"
        })
        + "\n\n"
    )

    last_molecule_num = -1
    announced_start = False

    while True:

        # ----------------------------------------------------------
        # 1. Detect first molecule (START trigger)
        # ----------------------------------------------------------
        if not announced_start:
            query_first = (
                "SELECT molecule_number FROM sbdd_molecule_generation_data "
                "WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s "
                "LIMIT 1 ALLOW FILTERING"
            )

            first_check = session.execute(
                query_first,
                (exp_uuid, sbdd_uuid, job_uuid)
            ).one()

            if first_check:
                yield (
                    "data: "
                    + json.dumps({
                        "system": "MOLECULE GENERATION STARTED AUTOMATICALLY VIA KAFKA",
                        "type": "start"
                    })
                    + "\n\n"
                )
                announced_start = True

        # ----------------------------------------------------------
        # 2. Fetch new molecules (> last_molecule_num)
        # ----------------------------------------------------------
        query_stream = (
            "SELECT molecule_number, smiles, docking_score, interaction_score, molecular_weight, "
            "status, docked_pdb_path, prediction_response_compound AS compound, "
            "category_analysis_json, progress_percentage, total_molecules, filtered_count, "
            "estimated_time_remaining, generation_timestamp "
            "FROM sbdd_molecule_generation_data "
            "WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s AND molecule_number > %s "
            "ORDER BY molecule_number ASC "
            "LIMIT 50 ALLOW FILTERING"
        )

        rows = session.execute(
            query_stream,
            (exp_uuid, sbdd_uuid, job_uuid, last_molecule_num)
        )

        has_new = False

        for row in rows:
            has_new = True
            last_molecule_num = row.molecule_number

            overall = next(
                (c for c in (row.category_analysis_json or [])
                 if c.get("Category") == "Overall"),
                {}
            )

            payload = {
                "molecule": row.molecule_number,
                "smiles": row.smiles,
                "docking_score": row.docking_score,
                "interaction_score": row.interaction_score,
                "mw": float(row.molecular_weight) if row.molecular_weight else None,
                "status": row.status,
                "pdb": row.docked_pdb_path,
                "compound": row.compound,
                "category": {
                    "Green": overall.get("Green", 0),
                    "Yellow": overall.get("Yellow", 0),
                    "Red": overall.get("Red", 0),
                },
                "progress": row.progress_percentage,
                "total": row.total_molecules,
                "filtered": row.filtered_count,
                "eta": row.estimated_time_remaining,
                "timestamp": (
                    row.generation_timestamp.isoformat()
                    if row.generation_timestamp else None
                )
            }

            yield "data: " + json.dumps(payload) + "\n\n"

        # ----------------------------------------------------------
        # 3. Heartbeat progress when no new molecules
        # ----------------------------------------------------------
        if not has_new and announced_start:
            query_progress = (
                "SELECT progress_percentage, total_molecules, filtered_count, "
                "estimated_time_remaining "
                "FROM sbdd_molecule_generation_data "
                "WHERE experiment_id = %s AND sbdd_id = %s AND job_id = %s "
                "LIMIT 1 ALLOW FILTERING"
            )

            prog = session.execute(
                query_progress,
                (exp_uuid, sbdd_uuid, job_uuid)
            ).one()

            if prog and prog.progress_percentage is not None:
                heartbeat = {
                    "status": "waiting",
                    "progress": prog.progress_percentage,
                    "generated": last_molecule_num + 1,
                    "total": prog.total_molecules or "?",
                    "eta": prog.estimated_time_remaining or "calculating..."
                }

                yield "data: " + json.dumps(heartbeat) + "\n\n"

        # Smooth non-blocking loop
        await asyncio.sleep(1.8)


# ----------------------------------------------------------
# 4. FASTAPI ENDPOINT (SSE)
# ----------------------------------------------------------
@router.get("/sbdd/molecules/{experiment_id}/{sbdd_id}/{job_id}/stream")
async def stream_molecules_endpoint(experiment_id: str, sbdd_id: str, job_id: str, request: Request):

    async def event_generator():
        async for event in live_molecule_stream(experiment_id, sbdd_id, job_id):
            if await request.is_disconnected():
                print(f"[SSE] Client disconnected: {job_id}")
                break
            yield event

    return StreamingResponse(event_generator(), media_type="text/event-stream")
