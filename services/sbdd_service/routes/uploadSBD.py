# import httpx
# from fastapi import (
#     APIRouter, 
#     HTTPException, 
#     File, 
#     UploadFile, 
#     status 
# )

# from fastapi.responses import JSONResponse 

# # ... rest of your imports ...
# from pydantic import BaseModel, EmailStr
# from uuid import UUID, uuid4
# from datetime import datetime, timedelta
# from common.db.cassandra_connector import get_cassandra_session
# import os, asyncio, random

# # Import Kafka tools for asynchronous events (OTP notification)
# from common.kafka.producer import send_kafka_message 

# # Initialize the router for this file
# router = APIRouter()
# session = get_cassandra_session() # Assumes this returns a valid Cassandra session

# TARGET_URL = "http://10.10.110.23:2250/predict/"

# # Initialize httpx client for external calls and handle the timeout
# client = httpx.AsyncClient(timeout=60.0) 


# @router.post("/{experiment_id}/sbdd/upload-pdb", status_code=status.HTTP_201_CREATED)
# async def upload_pdb(
#     experiment_id: str,
#     pdb_file: UploadFile = File(..., description="The PDB file to process")
# ) -> JSONResponse: # <-- Corrected function return type hint
#     """
#     Receives file via 'pdb_file', validates experiment_id in Cassandra, 
#     and forwards the file to the target prediction API, returning its result.
#     """
#     if experiment_id.lower() == "undefined":
#         raise HTTPException(status_code=400, detail="Experiment ID is missing or invalid")

#     # --- 1. Validate Experiment ID in Cassandra ---

#     # NOTE: Assuming 'experiment_id' in Cassandra is stored as a UUID.
#     # If the UUID is the PARTITION KEY, you may not need ALLOW FILTERING.
#     # FIX 1: Add ALLOW FILTERING
#     cql_query = "SELECT experiment_id FROM experiments WHERE experiment_id = %s LIMIT 1 ALLOW FILTERING"
#     rows_list = []

#     try:
#         exp_uuid = UUID(experiment_id)  # Convert string -> UUID (can raise ValueError)
#         rows = session.execute(cql_query, (exp_uuid,))
#         rows_list = list(rows)
        
#         print("Cassandra query executed. Rows:", rows_list)
#         print("Cassandra query executed. saikat's API will hit soon ==========>>>>>> Rows:", rows_list)

#     except ValueError:
#         # Catch invalid UUID format specifically
#         raise HTTPException(status_code=400, detail="Invalid experiment_id format (must be a valid UUID).")
#     except Exception as e:
#         print(f"Cassandra execution error for ID {experiment_id}: {e}")
#         raise HTTPException(
#             status_code=500,
#             detail=f"Database query failed during experiment validation: {e}"
#         )

#     if not rows_list:
#         raise HTTPException(
#             status_code=404,
#             detail=f"The experiment ID '{experiment_id}' is not present. You need to create the experiment before uploading the PDB file."
#         )

#     # --- 2. Hit the External Prediction API (Only if validation succeeds) ---

#     print("Experiment ID validated. Making the hit to the ML API...")
    
#     try:
#         file_content = await pdb_file.read()

#         files = {
#             'pdb_file': (
#                 pdb_file.filename,
#                 file_content,
#                 pdb_file.content_type
#             )
#         }

#         # Forward the request
#         response = await client.post(
#             TARGET_URL,
#             files=files  # Send as multipart/form-data
#         )

#         response.raise_for_status()
        
#         # 1. Parse the JSON response content
#         prediction_result = response.json()

#         # Generate a unique UUID for sbdd_id
#         sbdd_uuid = str(uuid4())

#         # Add the unique ID to the prediction result dictionary
#         prediction_result['expt_id'] = str(exp_uuid)
#         prediction_result['sbdd_id'] = sbdd_uuid
        
#         # 2. Print the parsed result to the logs
#         print(f"Prediction API Result: {prediction_result}")


#     except httpx.HTTPStatusError as e:
#         # Pass through the error status and message from the target API
#         raise HTTPException(
#             status_code=e.response.status_code,
#             detail=f"External API error: {e.response.text}"
#         )
#     except httpx.RequestError as e:
#         # Handle network or connection issues to the ML service
#         raise HTTPException(
#             status_code=503,
#             detail=f"Failed to connect to prediction service at {TARGET_URL}: {e}"
#         )
#     except Exception as e:
#         # Catch any unexpected errors during file reading or request handling
#         raise HTTPException(
#             status_code=500,
#             detail=f"An unexpected error occurred during API processing: {e}"
#         )

#     cql_insert = """
#     INSERT INTO sbdd_pocket_prediction (
#         experiment_id, sbdd_id, base_dir, depth, height, pocket_pdbs,
#         protein_dir, protein_file, ranked_types_file, width, x, y, z, updated_at
#     ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
#     """

#     try:
#         # Prepare parameters for insertion
#         insert_params = (
#             exp_uuid,                                      
#             sbdd_uuid,                                 
#             prediction_result['base_dir'],                 
#             prediction_result['box_dimensions']['depth'],  
#             prediction_result['box_dimensions']['height'], 
#             prediction_result['pocket_pdbs'],              
#             prediction_result['protein_dir'],
#             prediction_result['protein_file'],
#             prediction_result['ranked_types_file'],
#             prediction_result['box_dimensions']['width'],
#             prediction_result['top_pocket_center']['x'],
#             prediction_result['top_pocket_center']['y'],
#             prediction_result['top_pocket_center']['z'],
#             datetime.now()
#         )

#         session.execute(cql_insert, insert_params)
#         print(f"Successfully inserted sbdd_id: {sbdd_uuid} into sbdd_pocket_prediction.") # Corrected variable

#     except Exception as e:
#         # Log the failure but still return the result to the user
#         print(f"!!! CRITICAL: Failed to insert prediction results into Cassandra for ID {sbdd_uuid}: {e}") # Corrected variable
#         pass

#     # --- 4. Return the result from the external API (SUCCESS) ---
#     return JSONResponse(content=prediction_result)

 # services/sbdd_service/routes/uploadSBD.py

import httpx
from fastapi import APIRouter, HTTPException, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from uuid import UUID
from datetime import timedelta
from typing import Dict

# Existing Project Imports
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message # We won't use this directly here, but good to keep.

# New MinIO Import
from sbdd_service.core.minio_client import minio_client, MINIO_BUCKET

router = APIRouter()
session = get_cassandra_session()

# Pydantic Model for the client's request
class UploadStartRequest(BaseModel):
    filename: str # The name of the file (e.g., 'protein_1A2B.pdb')

@router.post("/{experiment_id}/sbdd/upload-pdb-start", status_code=status.HTTP_200_OK)
async def upload_pdb_start(
    experiment_id: str,
    request_data: UploadStartRequest
) -> Dict[str, str]:
    """
    Validates experiment_id and returns a pre-signed URL for direct upload to MinIO.
    """
    if experiment_id.lower() == "undefined":
        raise HTTPException(status_code=400, detail="Experiment ID is missing or invalid")

    # --- 1. Validate Experiment ID in Cassandra ---
    try:
        exp_uuid = UUID(experiment_id)
        cql_query = "SELECT experiment_id FROM experiments WHERE experiment_id = %s LIMIT 1 ALLOW FILTERING"
        rows = session.execute(cql_query, (exp_uuid,))
        
        if not list(rows):
             raise HTTPException(
                status_code=404,
                detail=f"The experiment ID '{experiment_id}' is not present."
            )
        
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid experiment_id format (must be a valid UUID).")
    except Exception as e:
        print(f"Cassandra execution error: {e}")
        raise HTTPException(status_code=500, detail=f"Database query failed: {e}")

    # --- 2. Generate Object Key and Pre-Signed URL ---
    # Object Key Format: {experiment_id}/{filename}
    object_key = f"{experiment_id}/{request_data.filename}"
    
    try:
        # Generates a URL for the client to PUT (upload) the file to, valid for 2 hour.
        presigned_url = minio_client.presigned_put_object(
            bucket_name=MINIO_BUCKET,
            object_name=object_key,
            expires=timedelta(hours=2),
        )
        
        # NOTE: MinIO MUST be configured to send a Kafka event upon successful object creation
        # to a topic (e.g., 'pdb-uploaded-events'). The worker will listen to this topic.
        
        return {
            "presigned_url": presigned_url,
            "object_key": object_key,
            "message": "File is ready to be uploaded directly. The prediction job will start automatically."
        }

    except Exception as e:
        print(f"MinIO pre-signing error: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to generate upload URL: {e}")

# IMPORTANT: Remove or disable the old upload_pdb function from this file.