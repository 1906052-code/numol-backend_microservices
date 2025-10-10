from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, EmailStr
from datetime import datetime
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.producer import send_kafka_message
from common.models.events import UserRegisteredEvent
import os, asyncio

router = APIRouter()
session = get_cassandra_session()
TOPIC = os.getenv("USER_REGISTERED_TOPIC", "user_registered")

class RegisterRequest(BaseModel):
    name: str
    email: EmailStr

@router.post("/register")
async def register_user(req: RegisterRequest):
    # Check if email already exists
    existing = session.execute(
        "SELECT email FROM users WHERE email=%s", [req.email]
    ).one()
    if existing:
        raise HTTPException(status_code=400, detail="User already registered")

    # Insert into Cassandra
    session.execute(
        """
        INSERT INTO users (email, name, created_at)
        VALUES (%s, %s, %s)
        """,
        (req.email, req.name, datetime.utcnow()),
    )
    print(f"✅ User inserted in Cassandra: {req.email}")

    # Send Kafka event
    event = UserRegisteredEvent(
        email=req.email, name=req.name, created_at=datetime.utcnow()
    ).dict()
    asyncio.create_task(send_kafka_message(TOPIC, event))

    return {"message": f"User {req.email} registered successfully"}
