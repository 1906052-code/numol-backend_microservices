from fastapi import (
    APIRouter,
    HTTPException,
    UploadFile,
    File,
    status
)
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
import os

router = APIRouter()
session = get_cassandra_session()

@router.post("/{experiment_id}/sbdd/upload-pdb", status_code=status.HTTP_201_CREATED)
async def upload_pdb(
    experiment_id: str,
    pdb_file: UploadFile = File(...),
):
    """
    Upload a PDB file linked to an existing experiment.
    """
    if not experiment_id or experiment_id.lower() == "undefined":
        raise HTTPException(status_code=400, detail="Experiment ID is missing or invalid")

    try:
        result = session.execute(
            "SELECT experiment_id FROM experiments WHERE experiment_id = %s LIMIT 1",
            [experiment_id]
        ).one()
    except Exception as e:
        print(f"❌ Cassandra query error: {e}")
        raise HTTPException(status_code=500, detail="Database query failed")

    if not result:
        raise HTTPException(
            status_code=404,
            detail=f"Experiment ID '{experiment_id}' not found. Please register it before upload."
        )

    upload_dir = os.path.join("/data/uploads/sbdd", experiment_id)
    os.makedirs(upload_dir, exist_ok=True)

    file_path = os.path.join(upload_dir, pdb_file.filename)

    with open(file_path, "wb") as f:
        f.write(await pdb_file.read())

    print(f"✅ Uploaded {pdb_file.filename} for experiment {experiment_id}")

    return {
        "message": f"PDB file '{pdb_file.filename}' uploaded successfully.",
        "experiment_id": experiment_id,
        "file_path": file_path
    }
