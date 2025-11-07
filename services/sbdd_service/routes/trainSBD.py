import httpx 
from fastapi import (
    APIRouter, 
    HTTPException, 
    File, 
    UploadFile, 
    status,
    Form # <-- Imported to handle simple form fields alongside the file
)

from fastapi.responses import JSONResponse 

# --- Core Dependencies ---
from pydantic import BaseModel, EmailStr
from uuid import UUID, uuid4 
from datetime import datetime, timedelta
# NOTE: Assuming common.db.cassandra_connector and common.kafka.producer are accessible
from common.db.cassandra_connector import get_cassandra_session 
from common.kafka.producer import send_kafka_message 
import os, asyncio, random, traceback 
import json # <-- Added to safely handle the JSON string config

# Initialize the router for this file
router = APIRouter()
session = get_cassandra_session() 

@router.post("/sbdd/train", status_code=status.HTTP_202_ACCEPTED)
async def train_model(
    # Get parameters from the multipart/form-data request body
    sbdd_id: str = Form(...), 
    receptor_file: UploadFile = File(...), # Matches 'receptor_file' in cURL
    config: str = Form(...),             # Matches 'config' (the JSON string) in cURL
):
    """
    Validates the sbdd_id, and if found, forwards the receptor file and
    the raw JSON configuration string to the internal training API via httpx.
    It then records the returned job_id in the sbdd_training_data table.
    """
    
    # 1. Validate the input string format
    try:
        UUID(sbdd_id) 
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"SBDD ID '{sbdd_id}' is not a valid UUID format."
        )

    # 2. Database Check
    cql_query = "SELECT sbdd_id FROM sbdd_pocket_prediction WHERE sbdd_id = %s ALLOW FILTERING"
    try:
        result_set = session.execute(cql_query, (sbdd_id,))
    except Exception as e:
        print(f"CRITICAL CASSANDRA ERROR: Failed to execute query for {sbdd_id}. Exception: {e}")
        traceback.print_exc()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="A database error occurred while verifying the SBDD ID."
        )
    
    is_found = len(result_set.all()) > 0
    
    if not is_found:
        print(f"ERROR: sbdd_id not found: {sbdd_id}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"SBDD ID '{sbdd_id}' not found in sbdd_pocket_prediction table. Cannot schedule training."
        )

    # 3. Forward Request to Internal Training Service
    TRAINING_SERVICE_URL = "http://10.10.110.21:2252/train" 
    
    # httpx expects 'files' for the file content (mimics @/path/to/file)
    # The file is passed as a tuple: (filename, file_content, content_type)
    files = {
        "receptor_file": (
            receptor_file.filename,
            receptor_file.file, 
            receptor_file.content_type
        )
    }
    # httpx expects 'data' for the form fields (mimics 'key="value"') # We pass the 'config' JSON string directly.
    data = {
        "config": config # This is the raw JSON string from the client
    }
    
    print(f"DEBUG: Forwarding to {TRAINING_SERVICE_URL} with data: {data}")

    try:
        # Increased timeout is safer for file uploads and long-running requests
        async with httpx.AsyncClient(timeout=60.0) as client: 
            response = await client.post(
                TRAINING_SERVICE_URL, 
                data=data,
                files=files
            )
            response.raise_for_status() # Raise exception for 4xx/5xx responses
            
        print(f"SUCCESS: Training job successfully triggered for SBDD ID: '{sbdd_id}'.")
        
        # Capture the successful JSON response from the internal service
        internal_response = response.json() 

        # 4. Extract job_id and record in Cassandra (NEW LOGIC)
        job_id = internal_response.get("job_id")
        
        if job_id:
            cql_insert = """
                INSERT INTO sbdd_training_data (job_id, sbdd_id, created_at) 
                VALUES (%s, %s, toTimestamp(now()))
            """
            try:
                # Execute the insertion
                session.execute(cql_insert, (job_id, sbdd_id))
                print(f"SUCCESS: Recorded job_id {job_id} for SBDD ID {sbdd_id} in sbdd_training_data.")
            except Exception as db_e:
                # Log a non-critical error, but don't fail the API call
                print(f"NON-CRITICAL CASSANDRA ERROR: Failed to record job_id {job_id}. Exception: {db_e}")
                traceback.print_exc()
        else:
             print(f"WARNING: Training API response missing 'job_id' key. Response: {internal_response}")

        return {
            "message": f"Training job successfully triggered for SBDD ID: '{sbdd_id}'.",
            "status": "TRAINING_TRIGGERED",
            "job_id": job_id, # Include job_id for client use
            "internal_response": internal_response 
        }
    
    except httpx.HTTPStatusError as e:
        # Handle non-2xx status codes from the internal service (like the 422)
        print(f"INTERNAL SERVICE ERROR: Failed to trigger training job for {sbdd_id}. Status: {e.response.status_code}, Detail: {e.response.text}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, 
            detail=f"Internal training service failed to accept the job. Status: {e.response.status_code}. Detail: {e.response.text}"
        )
    except httpx.RequestError as e:
        # Handle connection or timeout errors
        print(f"INTERNAL SERVICE CONNECTION ERROR: Failed to connect to training service for {sbdd_id}. Exception: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Failed to connect to the internal training service."
        )







# ==========================================
#          GET + POLLING ENTRYPOINT
# ==========================================
@router.get("/jobs/{job_id}/checkpoints", status_code=status.HTTP_200_OK)
async def get_checkpoints_for_job(job_id: str):
    """Trigger checkpoint polling dynamically per job_id."""
    try:
        UUID(job_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Job ID '{job_id}' is not a valid UUID format."
        )

    print(f"[{datetime.now()}] 🌐 Hit checkpoint API for job_id={job_id}")
    print(f"[{datetime.now()}] 🕒 Polling started (5 min interval × 8 cycles = 40 min).")

    # ✅ launch the polling for this job_id
    asyncio.create_task(poll_checkpoints(job_id, interval=300, total_cycles=8))

    # Fetch current checkpoint data from internal service
    internal_url = f"http://10.10.110.21:2252/jobs/{job_id}/checkpoints"
    try:
        async with httpx.AsyncClient(timeout=150.0) as client:
            response = await client.get(internal_url)
        if response.status_code != 200:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY,
                                detail=f"Internal service failed: {response.text}")
        return {
            "message": f"Polling for job {job_id} initiated. It will run every 5 min for 40 min.",
            "initial_data": response.json()
        }
    except httpx.RequestError as e:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                            detail=f"Connection error: {e}")

# ==========================================
#                 POLLER
# ==========================================
async def poll_checkpoints(job_id: str, interval: int = 300, total_cycles: int = 8):
    """Poll the same endpoint periodically (default = 5 min × 8 = 40 min)."""
    last_count = 0
    endpoint = f"http://localhost:8003/train/jobs/{job_id}/checkpoints"  ===>> change this route as per the server address 
    for cycle in range(1, total_cycles + 1):
        try:
            async with httpx.AsyncClient(timeout=60.0) as client:
                res = await client.get(endpoint)
                if res.status_code == 200:
                    data = res.json()
                    current = data.get("count", len(data.get("latest", [])))
                    if current > last_count:
                        print(f"[{datetime.now()}] ✅ Cycle {cycle}: {current - last_count} new checkpoints (total {current})")
                        last_count = current
                    else:
                        print(f"[{datetime.now()}] ⏳ Cycle {cycle}: no new checkpoints (total {current})")
                else:
                    print(f"[{datetime.now()}] ⚠️ Cycle {cycle}: error {res.status_code}")
        except Exception as e:
            print(f"[{datetime.now()}] ⚠️ Cycle {cycle}: exception {e}")

        if cycle < total_cycles:
            await asyncio.sleep(interval)

    print(f"[{datetime.now()}] ⏹️ Polling finished for job {job_id}. Hit the API again to restart.")