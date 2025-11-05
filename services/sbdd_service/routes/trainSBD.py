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
    
    # httpx expects 'data' for the form fields (mimics 'key="value"')
    # We pass the 'config' JSON string directly.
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

        return {
            "message": f"Training job successfully triggered for SBDD ID: '{sbdd_id}'.",
            "status": "TRAINING_TRIGGERED",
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
        