from fastapi import APIRouter, HTTPException, status, Query, Path # Import Path for clarity
from pydantic import BaseModel
from datetime import datetime
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
from common.models.events import ProjectRegisterEvent # NOTE: You might want a separate ExperimentRegisterEvent model
from uuid import uuid4
import os, asyncio

# Renaming the base model to reflect experiment attributes
class ExperimentBase(BaseModel):
    name: str
    description: str

router = APIRouter()
session = get_cassandra_session()
TOPIC = os.getenv("EXPERIMENT_RED_TOPIC", "experiment_registered")

@router.post("/projects/{project_id}/experiments", status_code=status.HTTP_201_CREATED)
async def create_experiment(
    req: ExperimentBase, # Use the renamed model
    project_id: str = Path(..., description="The UUID of the project this experiment belongs to."), 
    owner_id: str = Query(..., description="The ID of the project owner."), 
):
    experiment_name = req.name
    
    # --- 1. Check if experiment name already exists for this project/owner ---
    # BEST PRACTICE: The 'experiments' table PRIMARY KEY should be ((project_id), owner_id, experiment_name) 
    # OR ((owner_id, project_id), experiment_name) to avoid ALLOW FILTERING.
    try:
        existing = session.execute(
            """
            SELECT experiment_name FROM experiments 
            WHERE project_id=%s AND experiment_name=%s 
            ALLOW FILTERING
            """, 
            [project_id, experiment_name] # Check uniqueness *within* the project
        ).one()
    except Exception as e:
        print(f"ERROR executing Cassandra query: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, 
            detail="Database error during experiment existence check."
        )

    if existing:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, 
            detail=f"WARNING!!! Experiment name '{experiment_name}' already exists in project '{project_id}'."
        )

    experiment_id = uuid4()
    now = datetime.utcnow()
    experiment_status = "active"

    # --- 2. Insert into Cassandra ---
    # Added 'project_id' to the INSERT statement and the values tuple
    session.execute(
        """
        INSERT INTO experiments (experiment_id, project_id, owner_id, experiment_name, experiment_description, status, created_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            experiment_id,
            project_id,      # New: Linking to the project
            owner_id,
            experiment_name, 
            req.description, 
            experiment_status,
            now,
            now
        ), 
    )
    print(f"✅ Experiment inserted in Cassandra: {experiment_name} (ID: {experiment_id}) in Project {project_id}")

    # --- 3. Send Kafka event ---
    # NOTE: It's best practice to use a dedicated Pydantic model for the experiment event.
    event = {
        "experiment_id": str(experiment_id),
        "project_id": project_id, # New: Included in the event
        "owner_id": owner_id,
        "experiment_name": experiment_name, 
        "experiment_description": req.description, 
        "status": experiment_status, # Changed from project_status
        "created_at": now.isoformat()
    }
    asyncio.create_task(send_kafka_message(TOPIC, event))

    # --- 4. Return statement ---
    return {
        "message": f"Experiment ==> {experiment_name} registered successfully in Project {project_id}",
        "project_id": project_id, # New: Confirm the link
        "experiment_id": str(experiment_id),
        "experiment_description": req.description, 
        "created_at": now.isoformat() 
    }