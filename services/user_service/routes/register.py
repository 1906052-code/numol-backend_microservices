from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, EmailStr
from datetime import datetime, timezone
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
from common.models.events import UserRegisteredEvent
import os, asyncio
import uuid  # ← ADD THIS
import threading

router = APIRouter()
session = get_cassandra_session()
TOPIC = os.getenv("USER_REGISTERED_TOPIC", "user_registered")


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



class RegisterRequest(BaseModel):
    name: str
    email: EmailStr
    password: str

def get_password_hash(password: str) -> str:

    return f"{password}"

@router.post("/register")
async def register_user(req: RegisterRequest):
    # Check if email already exists
    existing = session.execute(
        "SELECT email FROM users WHERE email=%s", [req.email]
    ).one()
    if existing:
        raise HTTPException(status_code=400, detail="User already registered")

    hashed_password = get_password_hash(req.password)


    # 2. Insert into Cassandra (now includes the 'password' column)
    # NOTE: You must run the CQL command 'ALTER TABLE users ADD password text;' first.

    user_id = uuid.uuid4()  # ← Beautiful, unique, never repeats
    snowflake_id = snowflake_gen.next_id()
    session.execute(
        """
        INSERT INTO users (email, name, password, user_id,snowflake_id, created_at)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        # 4 parameters for (email, name, password, created_at)
        (req.email, req.name, hashed_password, user_id, snowflake_id, datetime.utcnow()), 
    )
    print(f"✅ User inserted in Cassandra: {req.email}")
    print(f"✅ User inserted in Cassandra --snowflake id is: {snowflake_id}")

    # Send Kafka event
    event = UserRegisteredEvent(
    email=req.email,
    name=req.name,
    user_id=str(user_id),
    snowflake_id = str(snowflake_id),
    password=req.password,
    created_at=datetime.utcnow().isoformat()   # ✔ Convert to string

    ).dict()

    asyncio.create_task(send_kafka_message(TOPIC, event))
    

    return {"message": f"User {req.email} registered successfully", "user_id": str(user_id), "snowflake id:": str(snowflake_id)}
