from pydantic import BaseModel, EmailStr
from datetime import datetime

class UserRegisteredEvent(BaseModel):
    email: EmailStr
    name: str
    created_at: datetime
