from fastapi import APIRouter, HTTPException, status, Query, Path
from pydantic import BaseModel
from datetime import datetime
from uuid import uuid4, UUID
import os, asyncio

from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message

class ExperimentBase(BaseModel):
    name: str
    description: str

router = APIRouter()
session = get_cassandra_session()
TOPIC = os.getenv("EXPERIMENT_RED_TOPIC", "experiment_registered")


@router.post("/{project_id}/create-experiments", status_code=status.HTTP_201_CREATED)
async def create_experiment(
    req: ExperimentBase,
    project_id: str = Path(...),
    owner_id: str = Query(...)
):

    # Clean ID
    project_id = project_id.strip()

    # Convert to UUIDs
    try:
        project_uuid = UUID(project_id)
    except:
        raise HTTPException(400, "Invalid project_id")

    try:
        owner_uuid = UUID(owner_id)
    except:
        raise HTTPException(400, "Invalid owner_id (must be UUID)")

    experiment_name = req.name

    # ❗ REMOVE duplicate-check query because Cassandra CANNOT filter on your schema
    # It was causing the 500 error earlier.

    # Insert experiment
    experiment_id = uuid4()
    now = datetime.utcnow()

    try:
        session.execute(
            """
            INSERT INTO experiments (
                experiment_id, created_at, experiment_description,
                experiment_name, owner_id_uuid, project_id,
                status, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                experiment_id,
                now,
                req.description,
                experiment_name,
                owner_uuid,    # MATCHES your Cassandra table
                project_uuid,
                "active",
                now
            )
        )
    except Exception as e:
        print("INSERT ERROR:", e)
        raise HTTPException(500, "Database insert failed")

    return {
        "message": "Experiment created successfully",
        "experiment_id": str(experiment_id),
        "project_id": str(project_uuid),
        "created_at": now.isoformat()
    }



@router.get("/{project_id}/list-experiments", status_code=status.HTTP_200_OK)
async def list_experiments(
    project_id: str = Path(...),
    owner_id: str = Query(...)
):

    project_id = project_id.strip()

    try:
        project_uuid = UUID(project_id)
    except:
        raise HTTPException(400, "Invalid project_id")

    try:
        owner_uuid = UUID(owner_id)
    except:
        raise HTTPException(400, "Invalid owner_id")

    try:
        rows = session.execute(
            """
            SELECT experiment_id, experiment_name, experiment_description,
                   status, created_at, updated_at
            FROM experiments
            WHERE project_id=%s AND owner_id_uuid=%s
            ALLOW FILTERING
            """,
            (project_uuid, owner_uuid)
        )
    except Exception as e:
        print("SELECT ERROR:", e)
        raise HTTPException(500, "Database select failed")

    experiments = []
    for r in rows:
        experiments.append({
            "experiment_id": str(r.experiment_id),
            "experiment_name": r.experiment_name,
            "experiment_description": r.experiment_description,
            "status": r.status,
            "created_at": r.created_at.isoformat() if r.created_at else None,
            "updated_at": r.updated_at.isoformat() if r.updated_at else None
        })

    return {
        "project_id": str(project_uuid),
        "owner_id": owner_id,
        "total_experiments": len(experiments),
        "experiments": experiments
    }
