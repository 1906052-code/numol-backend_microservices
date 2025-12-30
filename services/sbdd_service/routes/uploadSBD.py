# mini upload and the coordinates generation

import httpx
from fastapi import (
    APIRouter,
    HTTPException,
    File,
    UploadFile,
    status
)

from fastapi.responses import JSONResponse
from uuid import UUID, uuid4
from datetime import datetime, timedelta
from io import BytesIO

from common.db.cassandra_connector import get_cassandra_session
# from common.kafka.producer import send_kafka_message

from sbdd_service.core.minio_client import minio_client_internal, MINIO_BUCKET

router = APIRouter()
session = get_cassandra_session()

TARGET_URL = "http://10.10.110.23:2250/predict/"
client = httpx.AsyncClient(timeout=60.0)


@router.post("/{experiment_id}/sbdd/upload-pdb", status_code=status.HTTP_201_CREATED)
async def upload_pdb(
    experiment_id: str,
    pdb_file: UploadFile = File(..., description="PDB file to process")
):

    # --- 1. Validate Experiment ID ---
    try:
        exp_uuid = UUID(experiment_id)
        rows = list(session.execute(
            "SELECT experiment_id FROM experiments WHERE experiment_id=%s LIMIT 1",
            (exp_uuid,)
        ))

        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"Experiment '{experiment_id}' not found."
            )
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid Experiment ID (UUID required)")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Cassandra error: {e}")

    # --- Read file once (used for prediction and later MinIO upload) ---
    file_bytes = await pdb_file.read()

    # --- 2. Send file to Prediction API FIRST ---
    try:
        files = {"pdb_file": (pdb_file.filename, file_bytes, pdb_file.content_type)}
        response = await client.post(TARGET_URL, files=files)
        response.raise_for_status()
        prediction = response.json()
        print("Prediction API result received.")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Prediction API failed: {e}")

    # --- 3. Upload PDB to MinIO (only after success) ---
    object_key = f"{experiment_id}/uploads/{pdb_file.filename}"

    try:
        file_stream = BytesIO(file_bytes)

        minio_client_internal.put_object(
            bucket_name=MINIO_BUCKET,
            object_name=object_key,
            data=file_stream,
            length=len(file_bytes),
            content_type=pdb_file.content_type or "application/octet-stream"
        )
        print(f"📁 Uploaded to MinIO: {MINIO_BUCKET}/{object_key}")

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"MinIO upload failed: {e}")

    # --- 4. Prepare final prediction payload ---
    sbdd_uuid = str(uuid4())
    prediction["sbdd_id"] = sbdd_uuid
    prediction["expt_id"] = str(exp_uuid)
    prediction["uploaded_file_key"] = object_key

    # --- 5. Insert prediction into Cassandra ---
    try:
        insert_query = """
        INSERT INTO sbdd_pocket_prediction (
            experiment_id, sbdd_id, base_dir, depth, height, pocket_pdbs,
            protein_dir, protein_file, ranked_types_file,
            width, x, y, z, updated_at, uploaded_file_key
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        insert_params = (
            exp_uuid,
            sbdd_uuid,
            prediction['base_dir'],
            prediction['box_dimensions']['depth'],
            prediction['box_dimensions']['height'],
            prediction['pocket_pdbs'],
            prediction['protein_dir'],
            prediction['protein_file'],
            prediction['ranked_types_file'],
            prediction['box_dimensions']['width'],
            prediction['top_pocket_center']['x'],
            prediction['top_pocket_center']['y'],
            prediction['top_pocket_center']['z'],
            datetime.now(),
            object_key
        )

        session.execute(insert_query, insert_params)
        print(f"✔️ Cassandra insert OK for sbdd_id={sbdd_uuid}")

    except Exception as e:
        print(f"⚠️ Cassandra write error for sbdd_id={sbdd_uuid}: {e}")

    # --- 6. Send JSON result to client ---
    return JSONResponse(content=prediction)
