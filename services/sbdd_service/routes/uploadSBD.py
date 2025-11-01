from fastapi import (
    APIRouter, 
    HTTPException, 
    File, # Needed for dependency injection
    UploadFile, # Needed for file type hinting
    status # Needed for status.HTTP_201_CREATED
)
from pydantic import BaseModel, EmailStr
from uuid import UUID
from datetime import datetime, timedelta
from common.db.cassandra_connector import get_cassandra_session
import os, asyncio, random

# Import Kafka tools for asynchronous events (OTP notification)
from common.kafka.producer import send_kafka_message 

# Initialize the router for this file
router = APIRouter()
session = get_cassandra_session()

from uuid import UUID

@router.post("/{experiment_id}/sbdd/upload-pdb", status_code=status.HTTP_201_CREATED)
async def upload_pdb(
    experiment_id: str,
    pdb_file: UploadFile = File(...),
):
    if experiment_id.lower() == "undefined":
        raise HTTPException(status_code=400, detail="Experiment ID is missing or invalid")

    # Use %s placeholder (not uuid(?))
    cql_query = "SELECT experiment_id FROM experiments WHERE experiment_id = %s LIMIT 1 ALLOW FILTERING"

    try:
        exp_uuid = UUID(experiment_id)  # Convert string → UUID
        rows = session.execute(cql_query, (exp_uuid,))  #  Pass as tuple, not list

        rows_list = list(rows)
        print(" Cassandra query executed. Rows:", rows_list)

    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid experiment_id format (must be UUID).")
    except Exception as e:
        print(f"Cassandra execution error for ID {experiment_id}: {e}")
        rows_list = []

    if not rows_list:
        raise HTTPException(
            status_code=404,
            detail=f"The experiment ID '{experiment_id}' is not present. You need to create the experiment before uploading the PDB file."
        )

    return {
        "message": f"HEYYY, the experiment id is present.",
        "file_info": f"Ready to process {pdb_file.filename} for experiment {experiment_id}"
    }
