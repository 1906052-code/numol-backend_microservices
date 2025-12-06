from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, EmailStr
from datetime import datetime
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
from common.models.events import UserRegisteredEvent
import os, asyncio
import uuid  # ← ADD THIS

router = APIRouter()
session = get_cassandra_session()
TOPIC = os.getenv("USER_REGISTERED_TOPIC", "user_registered")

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
    session.execute(
        """
        INSERT INTO users (email, name, password, user_id, created_at)
        VALUES (%s, %s, %s, %s, %s)
        """,
        # 4 parameters for (email, name, password, created_at)
        (req.email, req.name, hashed_password, user_id, datetime.utcnow()), 
    )
    print(f"✅ User inserted in Cassandra: {req.email}")

    # Send Kafka event
    event = UserRegisteredEvent(
    email=req.email,
    name=req.name,
    user_id=str(user_id),
    password=req.password,
    created_at=datetime.utcnow().isoformat()   # ✔ Convert to string

    ).dict()

    asyncio.create_task(send_kafka_message(TOPIC, event))
    

    return {"message": f"User {req.email} registered successfully", "user_id": str(user_id)}
