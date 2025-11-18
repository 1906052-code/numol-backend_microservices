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
    password: str

def get_password_hash(password: str) -> str:
    # WARNING: This is a placeholder for demonstration purposes only.
    # In a real application, you MUST use a dedicated library like 'bcrypt' 
    # or 'passlib' (with Argon2 or Scrypt) for secure password hashing.
    # For now, we'll just prefix the password to simulate hashing.
    # Replace this function implementation immediately with a secure one.
    return f"{password}"

@router.post("/register")
async def register_user(req: RegisterRequest):
    # Check if email already exists
    existing = session.execute(
        "SELECT email FROM users WHERE email=%s", [req.email]
    ).one()
    if existing:
        raise HTTPException(status_code=400, detail="User already registered")

    hashed_password = ge               0.0s
 => => writing image sha256:44fa3c028f751bb1b49a1d3a58b3e4ed77t_password_hash(req.password)

    # 2. Insert into Cassandra (now includes the 'password' column)
    # NOTE: You must run the CQL command 'ALTER TABLE users ADD password text;' first.
    session.execute(
        """
        INSERT INTO users (email, name, password, created_at)
        VALUES (%s, %s, %s, %s)
        """,
        # 4 parameters for (email, name, password, created_at)
        (req.email, req.name, hashed_password, datetime.utcnow()), 
    )
    print(f"✅ User inserted in Cassandra: {req.email}")

    # Send Kafka event
    event = UserRegisteredEvent(
        email=req.email, name=req.name, password=req.password, created_at=datetime.utcnow()
    ).dict()
    asyncio.create_task(send_kafka_message(TOPIC, event))
    

    return {"message": f"User {req.email} registered successfully"}
