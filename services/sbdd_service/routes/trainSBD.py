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

# ==========================================
#          POLLER / STREAM GENERATOR
# ==========================================

async def checkpoint_event_generator(job_id: str, interval: int = 720, max_cycles: int = 120):
         
    cql_to_get_epochs_saveFreq = "SELECT num_of_epochs, frequency FROM sbdd_training_data WHERE job_id = %s"
    try:
        
       # Assuming 'session' is available globally or passed in context
        result = session.execute(cql_to_get_epochs_saveFreq, (UUID(job_id),)) 
        row = result.one() 
    
        if not row:

            raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job ID '{job_id}' not found in sbdd_training_data."
            )
        
    # Extract the values
        epochs = row.num_of_epochs 
        frequency = row.frequency
    
    # 2. Print the extracted values (as requested)
        print(f"DEBUG: Retrieved Job Metadata for ===========>>>>>>>>>>{job_id}: Epochs =====>>>>{epochs}, Frequency  =====>>>>>{frequency}")
    
    except Exception as e:

    # Handle database or UUID conversion errors
        print(f"ERROR: Failed to retrieve job metadata for {job_id}. Exception: {e}")
        raise HTTPException(
           status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
           detail=f"Database error while fetching job metadata: {e}"
         )

    # Now pass these values to the generator


    """
    Asynchronous generator that polls the internal service and yields SSE messages.
    """
    last_count = 0
    endpoint = f"{INTERNAL_TRAINING_SERVICE_HOST}/jobs/{job_id}/checkpoints"
    # New flag to track if the final checkpoint has been found
    final_checkpoint_found = False 

    print(f"[{datetime.now()}] 🚀 SSE Stream started for job {job_id}")
    print(f"[{datetime.now()}] 🔁 Polling every {interval} sec for max {max_cycles} cycles (or until completion/error).")

    for cycle in range(1, max_cycles + 1):
        try:
            # Check if the client disconnected (important for long-running streams)
            # This logic is more complex in Starlette/FastAPI, but generally handled by
            # the surrounding StreamingResponse when the generator raises an error or stops.

            async with httpx.AsyncClient(timeout=60.0) as client:
                res = await client.get(endpoint)

                if res.status_code == 200:
                    data = res.json()
                    latest_list = data.get("latest", [])
                    current = len(latest_list)

                    if current > last_count:
                        new_checkpoints = latest_list[last_count:]
                        
                        # Data to send to the client
                        update_msg = {
                            "job_id": job_id,
                            "cycle": cycle,
                            "new_checkpoints_count": current - last_count,
                            "total_checkpoints": current,
                            "new_checkpoints": new_checkpoints
                        }
                                         # 🔹 Write event to Cassandra
                        # Collect details for logging
                        log_details = []
                        for cp in new_checkpoints:

                            relative_path = cp.get("relative_to_job", "N/A")
                            full_path = cp.get("path", "")

                            checkpoint_number = 'N/A'
                            if 'model_' in full_path:
                                # 1. Extract the string '070'
                                checkpoint_num_str = full_path.split('model_')[-1].split('.pth')[0]
                                print("checkpoint_num_str ====================>>>>>>>>>> ",checkpoint_num_str)
                                try:
                                    # 2. Convert to integer to drop leading zeros, then back to string
                                    checkpoint_int = int(checkpoint_num_str)
                                    checkpoint_number = str(checkpoint_int)
                                    
                                    # --- NEW LOGIC: Check for final checkpoint ---
                                    if checkpoint_int == epochs:
                                        print(f"[{datetime.now()}] 🎉 FINAL CHECKPOINT FOUND! Checkpoint: {checkpoint_int}, Target Epochs: {epochs}", flush=True)
                                        final_checkpoint_found = True
                                    # ---------------------------------------------

                                except ValueError:
                                    # Handle case where the extracted part is not a valid number
                                    checkpoint_number = 'N/A' 
                            
                            log_details.append(f"RelPath: {relative_path}, CKPT Num: {checkpoint_number}")

                        # Print the collected details
                        print(f"[{datetime.now()}] ℹ️ New Checkpoints Details ========>>>>>>>: {'; '.join(log_details)}", flush=True)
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
                                  json.dumps(update_msg["new_checkpoints"]),
                               ),
                            )
                     
                            print(f"[{datetime.now()}] 💾 Stored cycle {cycle} for job {job_id} in SBDD_checkpoints.", flush=True)
                        except Exception as db_e:
                            print(f"[{datetime.now()}] ⚠️ Cassandra insert failed for cycle {cycle}: {db_e}", flush=True)

                        
                        # **YIELD in SSE format: data: <JSON>\n\n**
                        yield f"data: {json.dumps(update_msg)}\n\n"
                        
                        last_count = current
                        print(f"[{datetime.now()}] ✅ Cycle {cycle}: Sent {current - last_count} new checkpoints.")
                        
                        # --- NEW LOGIC: Stop streaming after sending the final checkpoint ---
                        if final_checkpoint_found:
                            yield f"event: job_status\ndata: {json.dumps({'job_id': job_id, 'status': 'completed', 'detail': f'Final checkpoint (Epoch {epochs}) found and streamed.'})}\n\n"
                            print(f"[{datetime.now()}] ⏹️ Final checkpoint found. Stopping stream for job {job_id}.")
                            return # Exit the generator
                        # --------------------------------------------------------------------
                    
                    else:
                        # Send a 'keep-alive' or status update for no new data
                        yield f"data: {json.dumps({'job_id': job_id, 'status': 'no_change', 'total_checkpoints': current})}\n\n"
                        print(f"[{datetime.now()}] ⏳ Cycle {cycle}: No new checkpoints (total {current}).")

                elif res.status_code == 404:
                    # Job finished or not found on the internal service
                    yield f"event: job_status\ndata: {json.dumps({'job_id': job_id, 'status': 'completed_or_not_found', 'detail': res.text})}\n\n"
                    print(f"[{datetime.now()}] ⏹️ Job {job_id} status 404/Complete. Closing stream.")
                    return # Exit the generator
                
                else:
                    # Internal Service Error (4xx, 5xx)
                    yield f"event: error\ndata: {json.dumps({'job_id': job_id, 'error': f'Internal service returned status {res.status_code}', 'detail': res.text})}\n\n"
                    print(f"[{datetime.now()}] ⚠️ Cycle {cycle}: HTTP {res.status_code} - {res.text}. Closing stream.")
                    return # Exit the generator

        except httpx.RequestError as e:
            # Connection error (e.g., service is down or unreachable)
            yield f"event: error\ndata: {json.dumps({'job_id': job_id, 'error': 'Connection to training service failed.', 'detail': str(e)})}\n\n"
            print(f"[{datetime.now()}] ❌ Connection Error: {e}. Closing stream.")
            return # Exit the generator

        if cycle < max_cycles:
            # Only wait if we haven't found the final checkpoint yet
            if not final_checkpoint_found:
                await asyncio.sleep(interval)
            else:
                # Break out of the loop immediately if the final checkpoint was just found
                break 
        else:
            # Final message after max cycles are reached
            yield f"event: job_status\ndata: {json.dumps({'job_id': job_id, 'status': 'polling_stopped', 'detail': 'Max polling cycles reached'})}\n\n"
            print(f"[{datetime.now()}] ⏹️ Polling finished for job {job_id} after {max_cycles} cycles.")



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