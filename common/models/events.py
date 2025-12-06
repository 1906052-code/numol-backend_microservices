from pydantic import BaseModel, EmailStr
from uuid import UUID
from datetime import datetime
from typing import Optional

class UserRegisteredEvent(BaseModel):
    email: EmailStr
    name: str
    password: str
    created_at: str


# --- Corrected Project Event ---
class ProjectRegisterEvent(BaseModel):
    """
    Event fired when a new project is created, for downstream consumers (like search or analytics).
    """
    project_id: str(project_id)# Use Pydantic type, not a hardcoded string
    owner_id: str # Critical for linking the project to the user
    project_name: str
    project_description: Optional[str] = None
    status: str
    created_at: datetime

# class OtherEvent(BaseModel):
#     # Placeholder for other common events
#     pass


# --- Corrected Experiments Event ---

class ExperimentRegisterEvent(BaseModel):
    """
    Event fired when a new experiment is created, for downstream consumers (like search or analytics).
    """
    experiment_id: UUID
    project_id: UUID  # Use UUID to match the path parameter's type convention if project_id is a UUID
    owner_id: str
    experiment_name: str
    experiment_description: Optional[str] = None
    status: str
    created_at: datetime



class SBDDTrainPayload(BaseModel):
    sbdd_id: str
    receptor_filename: str
    receptor_content_type: str
    receptor_b64: str         # base64 of PDB bytes
    config_json: str          # canonical JSON string