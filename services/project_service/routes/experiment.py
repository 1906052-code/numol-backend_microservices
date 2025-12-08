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


# @router.post("/{project_id}/create-experiments", status_code=status.HTTP_201_CREATED)
# async def create_experiment(
#     req: ExperimentBase,
#     project_id: str = Path(..., description="UUID of the project"),
#     owner_id: str = Query(..., description="Project owner ID"),
# ):

#     # --- 0. Clean incoming ID (fixes %0A issue) ---
#     project_id = project_id.strip()

#     # --- 0.1 Convert to UUID (fixes Cassandra error: invalid STRING constant) ---
#     try:
#         project_uuid = UUID(project_id)
#     except:
#         raise HTTPException(400, "Invalid project_id (not a UUID)")

#     experiment_name = req.name

#     # --- 1. Check if experiment name already exists ---
#     try:
#         existing = session.execute(
#             """
#             SELECT experiment_name FROM experiments
#             WHERE project_id=%s AND experiment_name=%s
#             ALLOW FILTERING
#             """,
#             [project_uuid, experiment_name]
#         ).one()
#     except Exception as e:
#         print(f"ERROR executing Cassandra query: {e}")
#         raise HTTPException(500, "Database error during experiment existence check.")

#     if existing:
#         raise HTTPException(
#             400,
#             f"Experiment '{experiment_name}' already exists in project '{project_uuid}'."
#         )

#     # --- 2. Insert new experiment ---
#     experiment_id = uuid4()
#     now = datetime.utcnow()
#     experiment_status = "active"
    
#     try:
#         owner_uuid = UUID(owner_id)
#     except:
#         raise HTTPException(400, "owner_id must be a UUID")


#     session.execute(
#         """
#         INSERT INTO experiments (
#             experiment_id, project_id, owner_uuid,
#             experiment_name, experiment_description,
#             status, created_at, updated_at
#         )
#         VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
#         """,
#         (
#             experiment_id,
#             project_uuid,
#             owner_uuid,
#             experiment_name,
#             req.description,
#             experiment_status,
#             now,
#             now
#         )
#     )
#     print(f"✅ Experiment created: {experiment_name} (ID: {experiment_id})")

#     # --- 3. Send Kafka event (safe serialization!) ---
#     event = {
#         "experiment_id": str(experiment_id),    # FIX 1
#         "project_id": str(project_uuid),        # FIX 2
#         "owner_id": owner_id,
#         "experiment_name": experiment_name,
#         "experiment_description": req.description,
#         "status": experiment_status,
#         "created_at": now.isoformat()           # FIX 3 (no datetime objects)
#     }

#     asyncio.create_task(send_kafka_message(TOPIC, event))

#     # --- 4. Response ---
#     return {
#         "message": f"Experiment '{experiment_name}' registered in project '{project_uuid}'",
#         "project_id": str(project_uuid),
#         "experiment_id": str(experiment_id),
#         "experiment_description": req.description,
#         "created_at": now.isoformat()
#     }




# @router.get("/{project_id}/list-experiments", status_code=status.HTTP_200_OK)
# async def list_experiments(
#     project_id: str = Path(..., description="UUID of the project"),
#     owner_id: str = Query(..., description="Owner ID of the user"),
# ):
#     """
#     Fetch all experiments under a specific project.
#     """

#     # -----------------------------
#     # 1. Validate project UUID
#     # -----------------------------
#     project_id = project_id.strip()
#     try:
#         project_uuid = UUID(project_id)
#     except:
#         raise HTTPException(400, "Invalid project_id (must be UUID).")

#     # -----------------------------
#     # 2. Fetch experiments
#     # -----------------------------
#     try:

#         try:

#             owner_uuid = UUID(owner_id)
#         except:
#             raise HTTPException(400, "owner_id must be a UUID")

#         rows = session.execute(
#             """
#             SELECT experiment_id, experiment_name, experiment_description,
#                    status, created_at, updated_at
#             FROM experiments
#             WHERE project_id=%s AND owner_uuid=%s
#             ALLOW FILTERING
#             """,
#             [project_uuid, owner_uuid]
#         )
#     except Exception as e:
#         print("DB ERROR:", e)
#         raise HTTPException(500, "Database error while retrieving experiments.")

#     # -----------------------------
#     # 3. Format JSON-safe output
#     # -----------------------------
#     experiments = []
#     for r in rows:
#         experiments.append({
#             "experiment_id": str(r.experiment_id),
#             "experiment_name": r.experiment_name,
#             "experiment_description": r.experiment_description,
#             "status": r.status,
#             "created_at": r.created_at.isoformat() if isinstance(r.created_at, datetime) else None,
#             "updated_at": r.updated_at.isoformat() if isinstance(r.updated_at, datetime) else None
#         })

#     # -----------------------------
#     # 4. Final Response
#     # -----------------------------
#     return {
#         "project_id": str(project_uuid),
#         "owner_id": owner_id,
#         "total_experiments": len(experiments),
#         "experiments": experiments
#     }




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

    # Check duplicate experiment name
    try:
        existing = session.execute(
            """
            SELECT experiment_name FROM experiments
            WHERE project_id=%s AND experiment_name=%s
            ALLOW FILTERING
            """,
            [project_uuid, experiment_name]
        ).one()
    except Exception as e:
        print("Existence check error:", e)
        raise HTTPException(500, "Database error checking experiment name")

    if existing:
        raise HTTPException(400, "Experiment already exists in this project.")

    # Insert
    experiment_id = uuid4()
    now = datetime.utcnow()

    try:
        session.execute(
            """
            INSERT INTO experiments (
                experiment_id, project_id, owner_id,
                experiment_name, experiment_description,
                status, created_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                experiment_id,
                project_uuid,
                owner_uuid,   # ✔ correct column name
                experiment_name,
                req.description,
                "active",
                now,
                now
            )
        )
    except Exception as e:
        print("Insert ERROR:", e)
        raise HTTPException(500, "Failed to insert experiment")

    # Response
    return {
        "message": "Experiment created",
        "project_id": str(project_uuid),
        "experiment_id": str(experiment_id),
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
            WHERE project_id=%s AND owner_id=%s
            ALLOW FILTERING
            """,
            [project_uuid, owner_uuid]  # ✔ correct column name
        )
    except Exception as e:
        print("SELECT error:", e)
        raise HTTPException(500, "Database error retrieving experiments")

    experiments = [
        {
            "experiment_id": str(r.experiment_id),
            "experiment_name": r.experiment_name,
            "experiment_description": r.experiment_description,
            "status": r.status,
            "created_at": r.created_at.isoformat() if r.created_at else None,
            "updated_at": r.updated_at.isoformat() if r.updated_at else None
        }
        for r in rows
    ]

    return {
        "project_id": str(project_uuid),
        "owner_id": owner_id,
        "total_experiments": len(experiments),
        "experiments": experiments
    }
