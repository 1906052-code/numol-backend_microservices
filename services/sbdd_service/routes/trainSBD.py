import httpx
from fastapi import (
    APIRouter, 
    HTTPException, 
    File, 
    UploadFile, 
    status 
)

from fastapi.responses import JSONResponse 

# ... rest of your imports ...
from pydantic import BaseModel, EmailStr
from uuid import UUID, uuid4 
from datetime import datetime, timedelta
from common.db.cassandra_connector import get_cassandra_session
import os, asyncio, random
import traceback # <-- Added for better error logging

from common.kafka.producer import send_kafka_message 

# Initialize the router for this file
router = APIRouter()
session = get_cassandra_session() 


@router.post("/sbdd/train", status_code=status.HTTP_202_ACCEPTED)
async def train_model(
    sbdd_id: str,
):
    """
    Checks if the given sbdd_id exists in the sbdd_pocket_prediction table
    by executing a CQL query against the global 'session' object.
    """
    
    cql_query = "SELECT sbdd_id FROM sbdd_pocket_prediction WHERE sbdd_id = %s ALLOW FILTERING"
    
    # 1. Validate the input string format
    try:
        # We perform this check to ensure the input is a valid UUID string
        # before passing it to the database query.
        UUID(sbdd_id) 
    except ValueError:
        # If the input string is not a valid UUID format, fail early with a 400 Bad Request
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"SBDD ID '{sbdd_id}' is not a valid UUID format."
        )

    try:
        # The database error suggests 'sbdd_id' is typed as TEXT in the schema, 
        # so we bind the string 'sbdd_id' directly instead of a UUID object.
        result_set = session.execute(cql_query, (sbdd_id,))
    except Exception as e:
        # Log the specific error and the full traceback for debugging the 500 error
        print(f"CRITICAL CASSANDRA ERROR: Failed to execute query for {sbdd_id}. Exception: {e}")
        print("--- FULL TRACEBACK START ---")
        traceback.print_exc()
        print("--- FULL TRACEBACK END ---")
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="A database error occurred while verifying the SBDD ID."
        )
    is_found = len(result_set.all()) > 0
    
    if is_found:
        print(f"SUCCESS: sbdd_id exists: {sbdd_id}. Training scheduled.")
        return {
            "message": f"Training job scheduled for SBDD ID: '{sbdd_id}'.",
            "status": "TRAINING_SCHEDULED",
            "cql_executed": cql_query
        }
    else:
        print(f"ERROR: sbdd_id not found: {sbdd_id}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"SBDD ID '{sbdd_id}' not found in sbdd_pocket_prediction table. Cannot schedule training."
        )
