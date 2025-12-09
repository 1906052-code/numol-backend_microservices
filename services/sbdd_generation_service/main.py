# services/sbdd_generation_service/main.py

from fastapi import FastAPI
from services.sbdd_generation_service.routes.sbdd_molecules_stream import router as molecule_stream_router

app = FastAPI(title="sbdd_generation_service_api")

# Include the correct router
app.include_router(molecule_stream_router)

@app.get("/sbdd_generation_service/health")
def health():
    return {"status": "ok", "message": "sbdd_generation_service_api running"}

@app.get("/health")
def health_simple():
    return {"status": "ok"}
