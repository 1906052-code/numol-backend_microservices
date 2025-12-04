from fastapi import FastAPI
from routes.project import router as project
from routes.experiment import router as experiment


app = FastAPI(title="Project Service")

app.include_router(project, prefix="/project", tags=["Project Registration"])
app.include_router(experiment, prefix="/experiment", tags=["Experiment Registration"])


@app.get("/project-service/health")
def root():
    return {"message": "Project Service is running!"}

@app.get("/health")
def health():
    return {"status": "ok"}