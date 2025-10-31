from fastapi import FastAPI, APIRouter, HTTPException, status, File, UploadFile, Depends, Path
from pydantic import BaseModel, Field
from typing import Optional, Any, Dict, List
from datetime import datetime
from uuid import UUID, uuid4
import asyncio
import os

# --- ARCHITECTURAL ALIGNMENT ---
# In a real environment, the following mocks would be replaced by:
# from common.db.cassandra_connector import get_cassandra_session
# from common.kafka.producer import send_kafka_message 
# from common.models.events import SBDDFileProcessedEvent

# --- MOCKS FOR EXTERNAL SERVICES (MinIO, Prediction, Cassandra, Kafka) ---

# Mock Cassandra Session (To simulate the return type of common/db/cassandra_connector.get_cassandra_session)
class MockCassandraSession:
    """Simulates the execute method of a real Cassandra session."""
    def execute(self, query: str, parameters: Optional[List[Any]] = None):
        if "SELECT status FROM experiments" in query:
            return MockRowSet(results=[{"status": "Created"}])
        if "SELECT protein_file FROM sbdd_results" in query:
             # Set a mock file URL here to test cleanup:
             # return MockRowSet(results=[{"protein_file": "minio://sbdd-bucket/test_old_file.pdb"}])
             return MockRowSet(results=[None])  
        print(f"Mock: Executing CASSANDRA: {query.strip().splitlines()[0]}...")
        return MockRowSet()

class MockRowSet:
    def __init__(self, results=None):
        self.results = results if results is not None else []
    def one(self):
        if self.results and self.results[0] is not None:
            return self.results[0]
        return None

def get_cassandra_session() -> MockCassandraSession:
    """Replaces the import from common.db.cassandra_connector."""
    return MockCassandraSession()

async def send_kafka_message(topic: str, message: Dict[str, Any]):
    """Replaces the import from common.kafka.producer."""
    print(f"Mock: Sending Kafka message to topic '{topic}' with experiment ID: {message.get('experiment_id')}.")
    await asyncio.sleep(0.01)

# MinIO/Prediction Mocks retained for workflow completion
async def predict(filename: str, content_type: str, file_bytes: bytes) -> Dict[str, Any]:
    """Mocks an asynchronous call to the external SBDD prediction service."""
    await asyncio.sleep(0.1) 
    return {
        "success": True,
        "data": {
            "top_pocket_center": {"x": 10.5, "y": -5.2, "z": 22.1},
            "box_dimensions": {"width": 15.0, "height": 15.0, "depth": 15.0},
            "pocket_pdbs": ["pocket_a.pdb", "pocket_b.pdb"],
            "ranked_types_file": f"ranked_{uuid4()}.txt",
            "protein_dir": f"/minio/data/proteins/{uuid4()}",
            "base_dir": f"/minio/data/base/{uuid4()}",
        }
    }

def upload_file_from_bytes(file_data: bytes, object_name: str, content_type: str) -> str:
    """Mocks file upload to MinIO and returns the resulting URL."""
    return f"minio://sbdd-bucket/{object_name}"

def delete_object(minio_url: str):
    """Mocks file deletion from MinIO."""
    print(f"Mock: Deleting file from MinIO at {minio_url}")

# --- CONFIGURATION ---
# Using environment variable for the Kafka topic
TOPIC = os.getenv("SBDD_FILE_UPLOADED_TOPIC", "sbdd_file_uploaded")

# --- DATA MODELS (Pydantic models for response/Cassandra schema) ---

class SBDDResultModel(BaseModel):
    """Pydantic model matching the Cassandra sbdd_results schema."""
    experiment_id: UUID 
    x: float
    y: float
    z: float
    width: float
    height: float
    depth: float
    pocket_pdbs: List[str]
    ranked_types_file: Optional[str] = None
    protein_dir: str
    protein_file: str
    base_dir: str
    updated_at: datetime = Field(default_factory=datetime.utcnow)

class UploadResponse(BaseModel):
    message: str
    data: SBDDResultModel


# --- FASTAPI ROUTER ---

router = APIRouter(prefix="/sbdd", tags=["Structure-Based Drug Design"])

@router.post("/{experiment_id}/upload-pdb", status_code=status.HTTP_201_CREATED, response_model=UploadResponse)
async def upload_pdb(
    experiment_id: UUID = Path(..., description="The UUID of the experiment."),
    pdb_file: UploadFile = File(...),
    session: MockCassandraSession = Depends(get_cassandra_session) # Using the dependency
):
    str_experiment_id = str(experiment_id)
    now = datetime.utcnow()

    # 1. Fetch Experiment and check existence
    try:
        experiment_exists = session.execute(
            "SELECT status FROM experiments WHERE experiment_id = %s", 
            [str_experiment_id]
        ).one()
    except Exception as e:
        print(f"ERROR fetching experiment: {e}")
        experiment_exists = None
    
    if not experiment_exists:
        raise HTTPException(status_code=404, detail=f"Experiment ID {str_experiment_id} not found in Cassandra.")

    # 2. Update Experiment Status to Pending
    session.execute(
        "UPDATE experiments SET status = %s, updated_at = %s WHERE experiment_id = %s",
        ["Pending", now, str_experiment_id]
    )

    # 3. Read File Bytes
    file_bytes = await pdb_file.read()

    # 4. Run prediction
    result = await predict(pdb_file.filename, pdb_file.content_type, file_bytes)
    
    if not result["success"]:
        # Update status to failed
        session.execute(
            "UPDATE experiments SET status = %s, updated_at = %s WHERE experiment_id = %s",
            ["Prediction Failed", datetime.utcnow(), str_experiment_id]
        )
        raise HTTPException(
            status_code=502,
            detail={"error": result.get("error", "Prediction service failed."), "details": result.get("details", {})}
        )

    response_data = result["data"]

    # 5. Check for previous SBDD record (to clean up MinIO)
    previous_sbdd = session.execute(
        "SELECT protein_file FROM sbdd_results WHERE experiment_id = %s",
        [str_experiment_id]
    ).one()
    
    if previous_sbdd and previous_sbdd.get('protein_file'):
        try:
            delete_object(previous_sbdd['protein_file'])
        except Exception as e:
            print(f"Warning: could not delete old protein file from MinIO: {e}")

    # 6. Upload new protein file to MinIO
    minio_url = upload_file_from_bytes(
        file_data=file_bytes,
        object_name=f"{str_experiment_id}/{pdb_file.filename}",
        content_type=pdb_file.content_type
    )

    # 7. Prepare data model for Cassandra upsert
    sbdd_data = SBDDResultModel(
        experiment_id=experiment_id,
        x=response_data["top_pocket_center"]["x"],
        y=response_data["top_pocket_center"]["y"],
        z=response_data["top_pocket_center"]["z"],
        width=response_data["box_dimensions"]["width"],
        height=response_data["box_dimensions"]["height"],
        depth=response_data["box_dimensions"]["depth"],
        pocket_pdbs=response_data["pocket_pdbs"],
        ranked_types_file=response_data.get("ranked_types_file"),
        protein_dir=response_data["protein_dir"],
        protein_file=minio_url,
        base_dir=response_data["base_dir"],
        updated_at=datetime.utcnow()
    )

    # 8. INSERT/UPDATE (Upsert) into Cassandra 'sbdd_results' table
    session.execute(
        """
        UPDATE sbdd_results SET 
            x = %s, y = %s, z = %s, width = %s, height = %s, depth = %s,
            pocket_pdbs = %s, ranked_types_file = %s, protein_dir = %s,
            protein_file = %s, base_dir = %s, updated_at = %s
        WHERE experiment_id = %s
        """,
        [
            sbdd_data.x, sbdd_data.y, sbdd_data.z, sbdd_data.width, sbdd_data.height, sbdd_data.depth,
            sbdd_data.pocket_pdbs, sbdd_data.ranked_types_file, sbdd_data.protein_dir,
            sbdd_data.protein_file, sbdd_data.base_dir, sbdd_data.updated_at,
            str_experiment_id
        ]
    )
    
    # 9. Final Experiment Status Update
    session.execute(
        "UPDATE experiments SET status = %s, updated_at = %s WHERE experiment_id = %s",
        ["Processed", datetime.utcnow(), str_experiment_id]
    )

    # 10. Send Kafka Event (Async fire-and-forget)
    event_data = sbdd_data.model_dump(mode='json', exclude_none=True)
    asyncio.create_task(send_kafka_message(TOPIC, event_data))

    # 11. Return response
    return {
        "message": "File processed successfully and SBDD data updated in Cassandra. Kafka event sent.",
        "data": sbdd_data.model_dump(exclude_none=True),
    }


# --- MAIN APP SETUP ---

app = FastAPI(title="PDB Upload & SBDD Service")
app.include_router(router)
