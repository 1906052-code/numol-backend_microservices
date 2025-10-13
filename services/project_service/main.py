from fastapi import FastAPI
from routes.project import router as project

app = FastAPI(title="Project Service")

app.include_router(project, prefix="/project", tags=["Project Registration"])
# app.include_router(login.router, prefix="/user", tags=["authentication"])


@app.get("/project-service/health")
def root():
    return {"message": "Project Service is running!"}
