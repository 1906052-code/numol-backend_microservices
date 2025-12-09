# services/sbdd_generation_service/main.py

from fastapi import FastAPI
from services.sbdd_generation_service.routes.sbdd_molecules_stream import router as molecule_stream_router
from fastapi.middleware.cors import CORSMiddleware


app = FastAPI(title="sbdd_generation_service_api")
app.include_router(molecule_stream_router)


origins = ["*"]   # Or restrict to frontend IP/domain later

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],  # <-- enables OPTIONS
    allow_headers=["*"],
)





@app.get("/sbdd_generation_service/health")
def health():
    return {"status": "ok", "message": "sbdd_generation_service_api running"}

@app.get("/health")
def health_simple():
    return {"status": "ok"}
