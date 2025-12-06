from fastapi import FastAPI
from routes.project import router as project
from routes.experiment import router as experiment
from fastapi.middleware.cors import CORSMiddleware



app = FastAPI(title="Project Service")


origins = ["*"]   # Or restrict to frontend IP/domain later

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],  # <-- enables OPTIONS
    allow_headers=["*"],
)

app.include_router(project, prefix="/project", tags=["Project Registration"])
app.include_router(experiment, prefix="/experiment", tags=["Experiment Registration"])


@app.get("/project-service/health")
def root():
    return {"message": "Project Service is running!"}

@app.get("/health")
def health():
    return {"status": "ok"}