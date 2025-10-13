from fastapi import APIRouter, HTTPException, status, Query
from pydantic import BaseModel
from datetime import datetime
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
from common.models.events import ProjectRegisterEvent
from uuid import uuid4
import os, asyncio

# NOTE: ProjectBase definition as provided in the prompt
class ProjectBase(BaseModel):
    name: str
    description: str

router = APIRouter()
session = get_cassandra_session()
# NOTE: Using a default topic name if the environment variable isn't set
TOPIC = os.getenv("PROJECT_RED_TOPIC", "project_registered")

@router.post("/create-project", status_code=status.HTTP_201_CREATED)
async def create_project(
    req: ProjectBase,
    owner_id: str = Query(..., description="The 12-digit alphanumeric ID of the project owner."), 
):
    project_name = req.name
    
    # 1. Check if project name already exists for this owner
    # FIX: Appended 'ALLOW FILTERING' to bypass Cassandra's safety check.
    # BEST PRACTICE NOTE: To avoid 'ALLOW FILTERING', your 'projects' table 
    # should have a PRIMARY KEY that includes both 'owner_id' (as partition key) 
    # and 'project_name' (as a clustering column), e.g., 
    # PRIMARY KEY ((owner_id), project_name).
    try:
        existing = session.execute(
            "SELECT project_name FROM projects WHERE project_name=%s AND owner_id=%s ALLOW FILTERING", 
            [project_name, owner_id]
        ).one()
    except Exception as e:
        # Handle potential connection or other unexpected Cassandra errors
        print(f"ERROR executing Cassandra query: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, 
            detail="Database error during project existence check."
        )

    if existing:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, # Use the correct client error status
            detail=f"WARNING!!! Project name '{project_name}' already exists for this owner."
        )

    project_id = uuid4()
    now = datetime.utcnow()
    project_status = "active"

    # 2. Insert into Cassandra (Already correct)
    session.execute(
        """
        INSERT INTO projects (project_id, owner_id, project_name, project_description, status, created_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            project_id,
            owner_id,
            project_name, 
            req.description, 
            project_status,
            now,
            now
        ), 
    )
    print(f"✅ Project inserted in Cassandra: {project_name} (ID: {project_id})")

    # 3. Send Kafka event (Already correct)
    # The Pydantic .dict() method converts UUID to str, which prevents the UUID serialization error in Kafka.
    event = ProjectRegisterEvent(
        project_id=project_id,
        owner_id=owner_id,
        project_name=project_name, 
        project_description=req.description, 
        status=project_status, 
        created_at=now
    ).dict()
    asyncio.create_task(send_kafka_message(TOPIC, event))

    # 4. Corrected return statement
    return {
        "message": f"Project ==> {project_name} registered successfully",
        "project_id": str(project_id),
        "project_description": req.description,  # Fixed: Use req.description
        "created_at": now.isoformat() # Fixed: Use now and format it correctly
    }