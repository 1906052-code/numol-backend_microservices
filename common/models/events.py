from pydantic import BaseModel, EmailStr
from uuid import UUID
from datetime import datetime
from typing import Optional

class UserRegisteredEvent(BaseModel):
    email: EmailStr
    name: str
    password: str
    created_at: datetime


# --- Corrected Project Event ---
class ProjectRegisterEvent(BaseModel):
    """
    Event fired when a new project is created, for downstream consumers (like search or analytics).
    """
    project_id: UUID # Use Pydantic type, not a hardcoded string
    owner_id: str # Critical for linking the project to the user
    project_name: str
    project_description: Optional[str] = None
    status: str
    created_at: datetime

# class OtherEvent(BaseModel):
#     # Placeholder for other common events
#     pass