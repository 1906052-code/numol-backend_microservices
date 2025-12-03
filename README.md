# numol-microservices


docker compose up --build -d

http://localhost:8089/  --- locust


        ============================= curls ===========================

Register

curl --location 'http://127.0.0.1:8001/user/register' \
--header 'Content-Type: application/json' \
--data-raw '{"name":"akankshu","email":"akankshu@gmail.com", "password":"akankshu1112"}'


Login

curl --location 'http://localhost:8001/user/login' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "grewal@example.com",
  "password": "mySecurePassword123"
}'


Otp request

curl --location 'http://localhost:8001/user/request-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "akankshu@gmail.com"
}'


8003
Verify OTP

curl --location 'http://localhost:8001/user/verify-otp' \
--header 'Content-Type: application/json' \
--data-raw '{
  "email": "akankshu@gmail.com",
  "otp": "773375" 
}'

Create-project

curl --location 'http://127.0.0.1:8002/project/create-project?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
    "name": "testin 1.3",
    "description": "testing 1.3"
}'


Create-experiments

curl --location 'http://127.0.0.1:8002/experiment/92db94be-9ec2-4544-ad1c-ae30d872fd07/create-experiments?owner_id=userABC12345' \
--header 'Content-Type: application/json' \
--data '{
    "name": "Experiment_Alpha 1.11",
    "description": "second test run for the project."
}'


upload-PDB and the saikat’s prediction API requests

curl --location 'http://localhost:8003/sbdd/2a677494-635a-494e-a063-e64f298a87df/sbdd/upload-pdb' \
--header 'accept: application/json' \
--form 'pdb_file=@"/home/akankshunagi/Downloads/parp1.pdb"'









from fastapi import APIRouter, HTTPException, status, Query
from pydantic import BaseModel
from datetime import datetime
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
from common.models.events import ProjectRegisterEvent
from uuid import uuid4
import os, asyncio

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
            status_code=status.HTTP_400_BAD_REQUEST, 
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
        "project_description": req.description, 
        "created_at": now.isoformat() 
    }