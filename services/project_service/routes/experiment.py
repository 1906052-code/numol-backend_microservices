from fastapi import APIRouter, HTTPException, status, Query, Path
from pydantic import BaseModel
from datetime import datetime, timezone
from uuid import uuid4, UUID
import os, asyncio
import threading


from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message

class ExperimentBase(BaseModel):
    name: str
    description: str

router = APIRouter()
session = get_cassandra_session()
TOPIC = os.getenv("EXPERIMENT_RED_TOPIC", "experiment_registered")


#─── Snowflake Generator ─────────────────────────────────────────────────────
CUSTOM_EPOCH = 1609459200000  # 2021-01-01 00:00:00 UTC

NODE_ID = int(os.getenv("SNOWFLAKE_NODE_ID", "0"))
if not (0 <= NODE_ID < 1024):
    raise ValueError("SNOWFLAKE_NODE_ID must be 0–1023")

class SnowflakeGenerator:
    def __init__(self, node_id: int, epoch: int = CUSTOM_EPOCH):
        self.node_id = node_id
        self.epoch = epoch
        self.sequence = 0
        self.last_timestamp = -1
        self.lock = threading.Lock()

    def _current_ms(self) -> int:
        return int(datetime.now(timezone.utc).timestamp() * 1000)

    def next_id(self) -> int:
        with self.lock:
            timestamp = self._current_ms()
            if timestamp < self.last_timestamp:
                raise Exception("Clock moved backwards!")
            if timestamp == self.last_timestamp:
                self.sequence = (self.sequence + 1) & 4095
                if self.sequence == 0:
                    while timestamp <= self.last_timestamp:
                        timestamp = self._current_ms()
            else:
                self.sequence = 0
            self.last_timestamp = timestamp
            return ((timestamp - self.epoch) << 22) | (self.node_id << 12) | self.sequence

snowflake_gen = SnowflakeGenerator(NODE_ID)
# ──────────────────────────────────────────────────────────────────────────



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

    # REMOVE duplicate-check query because Cassandra CANNOT filter on your schema
    # It was causing the 500 error earlier.

    # Insert experiment
    experiment_id = uuid4()
    snowflake_id = snowflake_gen.next_id()
    now = datetime.utcnow()

    try:
        session.execute(
            """
            INSERT INTO experiments (
                experiment_id, created_at, experiment_description,
                experiment_name, owner_id_uuid, project_id,
                status, updated_at, snowflake_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s ,%s)
            """,
            (
                experiment_id,
                now,
                req.description,
                experiment_name,
                owner_uuid,    # MATCHES your Cassandra table
                project_uuid,
                "active",
                now,
                snowflake_id
            )
        )
    except Exception as e:
        print("INSERT ERROR:", e)
        raise HTTPException(500, "Database insert failed")

    return {
        "message": "Experiment created successfully",
        "experiment_id": str(experiment_id),
        "snowflake_id" : str(snowflake_id),
        "project_id": str(project_uuid),
        "created_at": now.isoformat(),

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
                   status, created_at, updated_at, snowflake_id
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
            "snowflake_id":r.snowflake_id,
            "created_at": r.created_at.isoformat() if r.created_at else None,
            "updated_at": r.updated_at.isoformat() if r.updated_at else None
        })

    return {
        "project_id": str(project_uuid),
        "owner_id": owner_id,
        "total_experiments": len(experiments),
        "experiments": experiments,
        "snowflake_id":str(snowflake_id)
    }
