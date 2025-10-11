from pydantic import BaseModel, EmailStr
from datetime import datetime

class UserRegisteredEvent(BaseModel):
    email: EmailStr
    name: str
    password: str
    created_at: datetime
