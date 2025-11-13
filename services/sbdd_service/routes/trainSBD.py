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

from fastapi.responses import StreamingResponse # <-- New Import for stream the checkpoints after the interval here the httpx fails because it has the dependency on the uvicorn and in docker it is not working properly!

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
    Validates the sbdd_id, forwards the request, records the job_id,
    and now stores the 'epochs' value from the config.
    """
    
    # 1. Validate and Parse Config JSON
    try:
        config_data = json.loads(config)
        # Extract epochs value
        frequency = config_data.get("save_freq")
        if frequency is None or not isinstance(frequency, int):
            raise ValueError("config must contain a valid 'save-freq' field.")
        epochs = config_data.get("epochs")
        if epochs is None or not isinstance(epochs, int):
            raise ValueError("Config must contain a valid 'epochs' integer field.")
    except (json.JSONDecodeError, ValueError) as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid 'config' JSON format or missing/invalid 'epochs' or 'save-freq' field: {e}"
        )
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
                INSERT INTO sbdd_training_data (job_id, sbdd_id, num_of_epochs, frequency, created_at) 
                VALUES (%s, %s, %s, %s, toTimestamp(now()))
            """
            try:
                # Execute the insertion
                session.execute(cql_insert, (job_id, sbdd_id, epochs, frequency))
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



# --- Internal Service Constants ---
INTERNAL_TRAINING_SERVICE_HOST = "http://10.10.110.21:2252"

async def checkpoint_event_generator(job_id: str, interval: int = 720, max_cycles: int = 120):

    # -----------------------------
    # GET EPOCHS + SAVING FREQ
    # -----------------------------
    cql = "SELECT num_of_epochs, frequency FROM sbdd_training_data WHERE job_id=%s"

    try:
        row = session.execute(cql, (UUID(job_id),)).one()
        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Job {job_id} not found."
            )

        epochs = row.num_of_epochs
        frequency = row.frequency

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"DB error reading metadata: {e}"
        )

    endpoint = f"{INTERNAL_TRAINING_SERVICE_HOST}/jobs/{job_id}/checkpoints"
    final_checkpoint_found = False

    # -----------------------------
    # RESTORE LAST_COUNT (fix #1)
    # -----------------------------
    try:
        q = """
        SELECT total_checkpoints FROM sbdd_checkpoints
        WHERE job_id=%s ORDER BY cycle DESC LIMIT 1
        """
        r = session.execute(q, (UUID(job_id),)).one()
        last_count = r.total_checkpoints if r else 0

    except:
        last_count = 0

    print(f"[RESUME] last_count={last_count}")

    # -----------------------------
    # POLLING LOOP
    # -----------------------------
    for cycle in range(1, max_cycles + 1):

        try:
            async with httpx.AsyncClient(timeout=60) as client:
                resp = await client.get(endpoint)

        except httpx.RequestError as e:
            yield f"event: error\ndata: {json.dumps({'error': str(e)})}\n\n"
            return

        if resp.status_code == 200:
            body = resp.json()
            latest = body.get("latest", [])
            current = len(latest)

            # ----------------------------------
            # NEW CHECKPOINTS ARRIVED
            # ----------------------------------
            if current > last_count:

                new = latest[last_count:]

                # prepare event data
                update_msg = {
                    "job_id": job_id,
                    "cycle": cycle,
                    "new_checkpoints_count": current - last_count,
                    "total_checkpoints": current,
                    "new_checkpoints": new,
                }

                # ----------------------------------
                # PARSE & DETECT FINAL CHECKPOINT
                # ----------------------------------
                for cp in new:
                    full_path = cp.get("path", "")
                    checkpoint_int = -1

                    if "model_" in full_path:
                        try:
                            num_str = full_path.split("model_")[-1].split(".pth")[0]
                            checkpoint_int = int(num_str)
                        except:
                            checkpoint_int = -1

                        # FIX #2 (CORRECT POSITION)
                        if checkpoint_int == epochs:
                            print(f"FINAL EPOCH {epochs} FOUND for {job_id}")
                            final_checkpoint_found = True

                            payload = {
                                "job_id": job_id,
                                "status": "training_completed",
                                "checkpoint": checkpoint_int,
                                "epochs": epochs,
                                "timestamp": str(datetime.now())
                            }

                            try:
                                await send_kafka_message(
                                    topic="sbdd.final.checkpoint",
                                    key=str(job_id),
                                    value=payload
                                )
                            except Exception as e:
                                print(f"Kafka error: {e}")

                # ----------------------------------
                # SAVE TO DB
                # ----------------------------------
                try:
                    session.execute(
                        """
                        INSERT INTO SBDD_checkpoints (
                            job_id, cycle, event_time, new_checkpoints_count,
                            total_checkpoints, new_checkpoints
                        ) VALUES (%s, %s, toTimestamp(now()), %s, %s, %s)
                        """,
                        (
                            UUID(job_id),
                            cycle,
                            update_msg["new_checkpoints_count"],
                            update_msg["total_checkpoints"],
                            json.dumps(new),
                        )
                    )
                except Exception as e:
                    print(f"Cassandra insert error: {e}")

                # ----------------------------------
                # SEND EVENT TO CLIENT
                # ----------------------------------
                yield f"data: {json.dumps(update_msg)}\n\n"

                # FIX #3 — MUST update BEFORE printing
                delta = current - last_count
                last_count = current
                print(f"[CYCLE {cycle}] Sent {delta} new checkpoints.")

                # ----------------------------------
                # STOP STREAM IMMEDIATELY
                # ----------------------------------
                if final_checkpoint_found:
                    yield (
                        "event: job_status\n"
                        f"data: {json.dumps({'job_id': job_id, 'status': 'completed'})}\n\n"
                    )
                    return  # IMMEDIATE EXIT

            else:
                # No new checkpoints
                yield f"data: {json.dumps({'job_id': job_id, 'status': 'no_change'})}\n\n"

        elif resp.status_code == 404:
            yield f"event: job_status\ndata: {json.dumps({'status': 'completed_or_not_found'})}\n\n"
            return

        else:
            yield f"event: error\ndata: {json.dumps({'error': resp.text})}\n\n"
            return

        # sleep if still running
        if not final_checkpoint_found:
            await asyncio.sleep(interval)
        else:
            return

    # ----------------------------------
    # MAX CYCLES EXIT
    # ----------------------------------
    yield (
        "event: job_status\n"
        f"data: {json.dumps({'job_id': job_id, 'status': 'polling_stopped'})}\n\n"
    )


# ==========================================
#          API STREAMING ENDPOINT
# ==========================================
@router.get("/jobs/{job_id}/checkpoints", status_code=status.HTTP_200_OK)
async def stream_checkpoints_for_job(job_id: str):
    """
    Establishes a long-lived connection to stream checkpoint updates 
    using Server-Sent Events (SSE).
    """
    try:
        UUID(job_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Job ID '{job_id}' is not a valid UUID format."
        )

    # Return the StreamingResponse, passing the generator function
    return StreamingResponse(
        checkpoint_event_generator(job_id), 
        media_type="text/event-stream"
    )