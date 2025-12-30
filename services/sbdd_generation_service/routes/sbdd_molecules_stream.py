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
    
    # NEW: Track the highest molecule number we've seen
    last_molecule_number = 0
    
    # NEW: Get expected total molecules for this job
    total_molecules = 500  # Default to 500, we'll try to get real value
    try:
        total_query = """
            SELECT total_molecules 
            FROM numol_users.sbdd_molecule_generation_data
            WHERE job_id = %s 
            LIMIT 1
            ALLOW FILTERING
        """
        total_result = session.execute(total_query, (job_uuid,)).one()
        if total_result and total_result.total_molecules:
            total_molecules = total_result.total_molecules
            print(f"[SSE] Expected total molecules: {total_molecules}")
    except Exception as e:
        print(f"[SSE] Could not get total molecules: {e}")

    # >>> TIMEOUT FIX - Increase timeout for large batches
    last_data_time = time.time()
    NO_DATA_TIMEOUT = 300  # 5 minutes in seconds (increased for 500 molecules)
    
    # NEW: First, send all existing molecules
    print("[SSE] 🔍 Querying for existing molecules...")
    initial_query = """
        SELECT generation_session_id,
               molecule_number,
               molecule_gensnowflake_id,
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
          AND molecule_number IS NOT NULL
        ORDER BY molecule_number ASC
        ALLOW FILTERING
    """

    try:
        initial_rows = session.execute(initial_query, (exp_uuid, sbdd_uuid, job_uuid))
        initial_count = 0
        
        for row in initial_rows:
            key = (row.generation_session_id, row.molecule_number)
            
            if key not in seen:
                seen.add(key)
                initial_count += 1
                last_molecule_number = max(last_molecule_number, row.molecule_number)
                last_data_time = time.time()
                
                print(f"[SSE] 📤 Sending existing molecule {row.molecule_number}")
                
                payload = {
                    "type": "molecule",
                    "generation_session_id": str(row.generation_session_id),
                    "molecule_number": row.molecule_number,
                    "molecule_snowflake_id": str(row.molecule_gensnowflake_id),
                    "smiles": row.smiles or "",
                    "docking_score": float(row.docking_score) if row.docking_score else 0.0,
                    "interaction_score": float(row.interaction_score) if row.interaction_score else 0.0,
                    "mw": float(row.molecular_weight) if row.molecular_weight else 0.0,
                    "status": row.status or "processing",
                    "pdb": row.docked_pdb_path or "#",
                    "timestamp": (
                        row.generation_timestamp.isoformat()
                        if row.generation_timestamp else time.time()
                    )
                }
                
                yield f"data: {json.dumps(payload)}\n\n"
        
        print(f"[SSE] ✅ Sent {initial_count} existing molecules. Last molecule #: {last_molecule_number}")
        
        # Check if we already have all molecules
        if last_molecule_number >= total_molecules:
            print(f"[SSE] 🎉 All {total_molecules} molecules already generated!")
            yield f"data: {json.dumps({'type':'end','message':f'All {total_molecules} molecules already generated'})}\n\n"
            return
            
    except Exception as e:
        print(f"[SSE][ERROR] Initial query failed: {e}")
        yield f"data: {json.dumps({'type':'error','message':str(e)})}\n\n"

    # Now poll for new molecules
    poll_count = 0
    while True:
        try:
            poll_count += 1
            print(f"[SSE] 🔄 Poll #{poll_count} for new molecules...")
            print(f"[SSE] Looking for molecules > {last_molecule_number}")

            # Query for NEW molecules since last poll
            poll_query = """
                SELECT generation_session_id,
                       molecule_number,
                       molecule_gensnowflake_id,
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
                  AND molecule_number > %s
                  AND molecule_number IS NOT NULL
                ORDER BY molecule_number ASC
                ALLOW FILTERING
            """

            rows = session.execute(poll_query, (exp_uuid, sbdd_uuid, job_uuid, last_molecule_number))
            found_new = False
            new_count = 0

            for row in rows:
                key = (row.generation_session_id, row.molecule_number)

                if key in seen:
                    continue

                seen.add(key)
                found_new = True
                new_count += 1
                last_molecule_number = row.molecule_number
                last_data_time = time.time()  # Reset timeout

                print(f"[SSE] 🆕 New molecule {row.molecule_number} "
                      f"(session={row.generation_session_id})")

                payload = {
                    "type": "molecule",
                    "generation_session_id": str(row.generation_session_id),
                    "molecule_number": row.molecule_number,
                    "molecule_snowflake_id": str(row.molecule_gensnowflake_id),
                    "smiles": row.smiles or "",
                    "docking_score": float(row.docking_score) if row.docking_score else 0.0,
                    "interaction_score": float(row.interaction_score) if row.interaction_score else 0.0,
                    "mw": float(row.molecular_weight) if row.molecular_weight else 0.0,
                    "status": row.status or "processing",
                    "pdb": row.docked_pdb_path or "#",
                    "timestamp": (
                        row.generation_timestamp.isoformat()
                        if row.generation_timestamp else time.time()
                    )
                }

                yield f"data: {json.dumps(payload)}\n\n"

                # Small delay to prevent overwhelming frontend
                await asyncio.sleep(0.01)
            
            if new_count > 0:
                print(f"[SSE] 📨 Sent {new_count} new molecules")
                
                # Check if we've reached the expected total
                if last_molecule_number >= total_molecules:
                    print(f"[SSE] 🎉 Generation complete! Reached {total_molecules} molecules")
                    yield f"data: {json.dumps({'type':'end','message':f'Generated {total_molecules} molecules','total': total_molecules})}\n\n"
                    break

            # >>> TIMEOUT CHECK
            if not found_new:
                idle_seconds = time.time() - last_data_time
                print(f"[SSE] ⏳ No new data for {int(idle_seconds)}s. Last molecule: {last_molecule_number}")

                # Send heartbeat
                yield f"data: {json.dumps({'type':'heartbeat','message':'⏳ ⏳ ⏳ Waiting for new molecules...'})}\n\n"

                # Check if generation might be complete
                if idle_seconds >= 60 and last_molecule_number > 0:  # After 1 minute of no data
                    # Check if we have enough molecules
                    count_query = """
                        SELECT COUNT(*) as cnt 
                        FROM numol_users.sbdd_molecule_generation_data
                        WHERE job_id = %s
                        ALLOW FILTERING
                    """
                    count_result = session.execute(count_query, (job_uuid,)).one()
                    current_count = count_result.cnt if count_result else 0
                    
                    print(f"[SSE] 📊 Current count: {current_count}/{total_molecules}")
                    
                    if current_count >= total_molecules:
                        print(f"[SSE] 🎉 Generation appears complete! Have {current_count} molecules")
                        yield f"data: {json.dumps({'type':'end','message':f'Generation completed with {current_count} molecules','total': current_count})}\n\n"
                        break

                if idle_seconds >= NO_DATA_TIMEOUT:
                    print("[SSE] ⛔ No data for 5 minutes — closing stream")
                    # Send completion message
                    yield f"data: {json.dumps({'type':'end','reason':'inactivity_timeout','last_molecule': last_molecule_number})}\n\n"
                    break

        except Exception as e:
            print("[SSE][ERROR]", e)
            yield f"data: {json.dumps({'type':'error','message':str(e)})}\n\n"

        # Wait before next poll
        await asyncio.sleep(4)  # Poll every 4 seconds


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


@router.get("/count/{job_id}")
async def get_molecule_count(job_id: str):
    """Debug endpoint to check how many molecules are actually in DB"""
    try:
        job_uuid = UUID(job_id)
        
        # Count all molecules for this job
        count_query = """
            SELECT COUNT(*) as total_count, 
                   MAX(molecule_number) as max_number,
                   MIN(molecule_number) as min_number
            FROM numol_users.sbdd_molecule_generation_data
            WHERE job_id = %s
            ALLOW FILTERING
        """
        
        count_result = session.execute(count_query, (job_uuid,)).one()
        
        # Also get sample of molecules
        sample_query = """
            SELECT molecule_number, smiles, docking_score, status, generation_timestamp
            FROM numol_users.sbdd_molecule_generation_data
            WHERE job_id = %s
            LIMIT 20
            ALLOW FILTERING
        """
        
        sample_result = session.execute(sample_query, (job_uuid,))
        samples = []
        
        for row in sample_result:
            samples.append({
                "molecule_number": row.molecule_number,
                "smiles": row.smiles,
                "docking_score": row.docking_score,
                "status": row.status,
                "timestamp": row.generation_timestamp.isoformat() if row.generation_timestamp else None
            })
        
        return {
            "job_id": job_id,
            "total_count": count_result.total_count if count_result else 0,
            "max_molecule_number": count_result.max_number if count_result else 0,
            "min_molecule_number": count_result.min_number if count_result else 0,
            "samples": samples
        }
        
    except Exception as e:
        return {"error": str(e)}