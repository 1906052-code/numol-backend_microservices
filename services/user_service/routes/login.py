from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, EmailStr
from datetime import datetime, timedelta
from common.db.cassandra_connector import get_cassandra_session
from .register import get_password_hash # Import the hashing function from register.py
import os, asyncio, random

# Import Kafka tools for asynchronous events (OTP notification)
from common.kafka.producer import send_kafka_message 

router = APIRouter()
session = get_cassandra_session()

# --- OTP Configuration ---
OTP_TOPIC = os.getenv("OTP_SENT_TOPIC", "otp_requests")
OTP_LIFETIME_MINUTES = 10

# --- Request Models ---

class StandardLoginRequest(BaseModel):
    """Model for the traditional email/password login flow."""
    email: EmailStr
    password: str

class OTPRequest(BaseModel):
    """Model for the first step of OTP login: requesting the code."""
    email: EmailStr

class OTPVerify(BaseModel):
    """Model for the second step of OTP login: submitting the code."""
    email: EmailStr
    otp: str

# 1. TRADITIONAL LOGIN (Email & Password)
# =====================================================================

@router.post("/login")
async def login_user(req: StandardLoginRequest):
    """Handles the traditional login flow using email and password."""
    user_row = session.execute(
        "SELECT email, name, password, user_id, snowflake_id FROM users WHERE email=%s", [req.email]
    ).one()

    if not user_row:
        raise HTTPException(status_code=401, detail="Invalid credentials")

    # Verification: Compare hash of provided password with stored hash
    stored_hashed_password = user_row.password
    provided_hashed_password = get_password_hash(req.password)
    
    if provided_hashed_password != stored_hashed_password:
        raise HTTPException(status_code=401, detail="Invalid credentials")

    # Success: Generate token
    return {
        "message": f"User {user_row.name} logged in successfully via password.",
        "email": user_row.email,
        "name": user_row.name,
        "user_id": str(user_row.user_id),
        "snowflake_id" :str(user_row.snowflake_id)
    }

# 2. OTP LOGIN (Passwordless Flow)
# =====================================================================

@router.post("/request-otp")
async def request_otp(req: OTPRequest):
    """Generates an OTP, stores it in Cassandra, and sends a Kafka event for delivery."""
    existing_user = session.execute(
        "SELECT email FROM users WHERE email=%s", [req.
        email]
    ).one()
    
    if not existing_user:
        raise HTTPException(status_code=400, detail="User not found.")

    # 1. Generate and calculate expiry
    otp_code = str(random.randint(100000, 999999))
    expires_at = datetime.utcnow() + timedelta(minutes=OTP_LIFETIME_MINUTES)
    
    # 2. Store OTP
    session.execute(
        """
        INSERT INTO otps (email, otp_code, expires_at)
        VALUES (%s, %s, %s)
        """,
        (req.email, otp_code, expires_at),
    )
    print(f"✅ OTP generated and stored for {req.email}. OTP: {otp_code} (Expires: {expires_at})")

    # 3. Send Kafka event for external delivery (Email/SMS service)
    otp_event = {
        "email": req.email, 
        "otp_code": otp_code, 
        "expires_at": expires_at.isoformat()
    }
    asyncio.create_task(send_kafka_message(OTP_TOPIC, otp_event))

    return {"message": f"OTP requested successfully. Code valid for {OTP_LIFETIME_MINUTES} minutes."}


@router.post("/verify-otp")
async def verify_otp(req: OTPVerify):
    """Verifies the submitted OTP against the stored code."""
    otp_row = session.execute(
        "SELECT otp_code, expires_at FROM otps WHERE email=%s", [req.email]
    ).one()
    
    if not otp_row:
        raise HTTPException(status_code=401, detail="Invalid OTP or session expired.")

    # Check Expiration
    if datetime.utcnow() > otp_row.expires_at:
        session.execute("DELETE FROM otps WHERE email=%s", [req.email])
        raise HTTPException(status_code=401, detail="OTP has expired.")
    
    # Check OTP Match
    if req.otp != otp_row.otp_code:
        raise HTTPException(status_code=401, detail="Invalid OTP.")

    # Success: Cleanup and Token Generation
    session.execute("DELETE FROM otps WHERE email=%s", [req.email])

    user_details = session.execute(
        "SELECT name, email, user_id FROM users WHERE email=%s", [req.email]
    ).one()

    return {
        "message": f"User {user_details.name} logged in successfully via OTP.",
        "email": user_details.email,
        "name": user_details.name,
        "user_id": str(user_details.user_id)
    }
