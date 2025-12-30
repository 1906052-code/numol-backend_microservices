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
    
    # Track the highest molecule number we've seen
    last_molecule_number = 0
    
    # Get expected total molecules for this job
    total_molecules = 500  # Default to 500
    try:
        total_query = """
            SELECT total_molecules 
            FROM sbdd_molecule_generation_data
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

    # >>> TIMEOUT SETTINGS
    last_data_time = time.time()
    NO_DATA_TIMEOUT = 300  # 5 minutes in seconds
    
    # FIRST: Send all existing molecules
    print("[SSE] 🔍 Querying for existing molecules...")
    
    # FIXED: Remove "IS NOT NULL" condition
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
        FROM sbdd_molecule_generation_data
        WHERE experiment_id = %s
          AND sbdd_id = %s
          AND job_id = %s
        ALLOW FILTERING
    """

    try:
        initial_rows = session.execute(initial_query, (exp_uuid, sbdd_uuid, job_uuid))
        initial_count = 0
        
        for row in initial_rows:
            # Skip if molecule_number is None
            if row.molecule_number is None:
                continue
                
            key = (row.generation_session_id, row.molecule_number)
            
            if key not in seen:
                seen.add(key)
                initial_count += 1
                last_molecule_number = max(last_molecule_number, row.molecule_number)
                last_data_time = time.time()
                
                print(f"[SSE] 📤 Sending existing molecule {row.molecule_number}")
                
                # Prepare payload with proper type conversions
                payload = {
                    "type": "molecule",
                    "generation_session_id": str(row.generation_session_id),
                    "molecule_number": row.molecule_number,
                    "molecule_snowflake_id": str(row.molecule_gensnowflake_id),
                    "smiles": row.smiles or "",
                    "docking_score": float(row.docking_score) if row.docking_score is not None else 0.0,
                    "interaction_score": float(row.interaction_score) if row.interaction_score is not None else 0.0,
                    "mw": float(row.molecular_weight) if row.molecular_weight is not None else 0.0,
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

    # NOW: Poll for new molecules
    poll_count = 0
    while True:
        try:
            poll_count += 1
            print(f"[SSE] 🔄 Poll #{poll_count} for new molecules...")
            print(f"[SSE] Looking for molecules > {last_molecule_number}")

            # FIXED: Remove "IS NOT NULL" condition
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
                FROM sbdd_molecule_generation_data
                WHERE experiment_id = %s
                  AND sbdd_id = %s
                  AND job_id = %s
                ALLOW FILTERING
            """

            rows = session.execute(poll_query, (exp_uuid, sbdd_uuid, job_uuid))
            found_new = False
            new_count = 0

            for row in rows:
                # Skip if molecule_number is None
                if row.molecule_number is None:
                    continue
                    
                # Skip if molecule_number <= last_molecule_number
                if row.molecule_number <= last_molecule_number:
                    continue
                    
                key = (row.generation_session_id, row.molecule_number)

                if key in seen:
                    continue

                seen.add(key)
                found_new = True
                new_count += 1
                last_molecule_number = row.molecule_number
                last_data_time = time.time()

                print(f"[SSE] 🆕 New molecule {row.molecule_number} "
                      f"(session={row.generation_session_id})")

                payload = {
                    "type": "molecule",
                    "generation_session_id": str(row.generation_session_id),
                    "molecule_number": row.molecule_number,
                    "molecule_snowflake_id": str(row.molecule_gensnowflake_id),
                    "smiles": row.smiles or "",
                    "docking_score": float(row.docking_score) if row.docking_score is not None else 0.0,
                    "interaction_score": float(row.interaction_score) if row.interaction_score is not None else 0.0,
                    "mw": float(row.molecular_weight) if row.molecular_weight is not None else 0.0,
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
                if idle_seconds >= 60 and last_molecule_number > 0:
                    # Check if we have enough molecules
                    count_query = """
                        SELECT COUNT(*) as cnt 
                        FROM sbdd_molecule_generation_data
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
                    yield f"data: {json.dumps({'type':'end','reason':'inactivity_timeout','last_molecule': last_molecule_number})}\n\n"
                    break

        except Exception as e:
            print("[SSE][ERROR]", e)
            yield f"data: {json.dumps({'type':'error','message':str(e)})}\n\n"

        # Wait before next poll
        await asyncio.sleep(4)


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


# OPTIMIZED VERSION: Create a materialized view for better performance
# Run this in Cassandra CQLSH first:
"""
CREATE MATERIALIZED VIEW IF NOT EXISTS sbdd_molecules_by_job AS
    SELECT * FROM sbdd_molecule_generation_data
    WHERE job_id IS NOT NULL 
      AND experiment_id IS NOT NULL 
      AND sbdd_id IS NOT NULL
      AND molecule_number IS NOT NULL
      AND generation_session_id IS NOT NULL
    PRIMARY KEY (job_id, experiment_id, sbdd_id, molecule_number, generation_session_id);
"""

# If you create the materialized view, use this optimized query:
async def live_molecule_stream_optimized(experiment_id: str, sbdd_id: str, job_id: str):
    # ... same setup code ...
    
    # Use materialized view if it exists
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
        FROM sbdd_molecules_by_job
        WHERE job_id = %s
          AND experiment_id = %s
          AND sbdd_id = %s
          AND molecule_number > %s
    """
    
    # No ALLOW FILTERING needed with materialized view!
    rows = session.execute(poll_query, (job_uuid, exp_uuid, sbdd_uuid, last_molecule_number))
    
    # ... rest of the code ...


@router.get("/debug/count/{job_id}")
async def debug_molecule_count(job_id: str):
    """Debug endpoint to check molecule counts in database"""
    try:
        job_uuid = UUID(job_id)
        
        # Get total count
        count_query = """
            SELECT COUNT(*) as total_count
            FROM sbdd_molecule_generation_data
            WHERE job_id = %s
            ALLOW FILTERING
        """
        
        count_result = session.execute(count_query, (job_uuid,)).one()
        total = count_result.total_count if count_result else 0
        
        # Get molecule number statistics
        stats_query = """
            SELECT molecule_number, generation_session_id
            FROM sbdd_molecule_generation_data
            WHERE job_id = %s
            ALLOW FILTERING
        """
        
        stats_result = session.execute(stats_query, (job_uuid,))
        
        molecule_numbers = []
        session_ids = set()
        
        for row in stats_result:
            if row.molecule_number is not None:
                molecule_numbers.append(row.molecule_number)
            if row.generation_session_id:
                session_ids.add(row.generation_session_id)
        
        # Calculate stats
        if molecule_numbers:
            max_num = max(molecule_numbers)
            min_num = min(molecule_numbers)
            missing = [i for i in range(1, max_num + 1) if i not in molecule_numbers]
        else:
            max_num = 0
            min_num = 0
            missing = []
        
        return {
            "job_id": job_id,
            "total_molecules": total,
            "max_molecule_number": max_num,
            "min_molecule_number": min_num,
            "unique_sessions": len(session_ids),
            "missing_numbers": missing[:50],  # First 50 missing numbers
            "has_gaps": len(missing) > 0,
            "expected_total": 500
        }
        
    except Exception as e:
        return {"error": str(e)}


@router.get("/debug/sample/{job_id}")
async def debug_sample_molecules(job_id: str, limit: int = 20):
    """Get sample molecules for debugging"""
    try:
        job_uuid = UUID(job_id)
        
        query = """
            SELECT molecule_number, 
                   smiles, 
                   docking_score,
                   interaction_score,
                   status,
                   generation_timestamp
            FROM sbdd_molecule_generation_data
            WHERE job_id = %s
            LIMIT %s
            ALLOW FILTERING
        """
        
        rows = session.execute(query, (job_uuid, limit))
        
        samples = []
        for row in rows:
            samples.append({
                "molecule_number": row.molecule_number,
                "smiles": row.smiles,
                "docking_score": float(row.docking_score) if row.docking_score is not None else None,
                "interaction_score": float(row.interaction_score) if row.interaction_score is not None else None,
                "status": row.status,
                "timestamp": row.generation_timestamp.isoformat() if row.generation_timestamp else None
            })
        
        return {
            "job_id": job_id,
            "samples": samples,
            "total_returned": len(samples)
        }
        
    except Exception as e:
        return {"error": str(e)}