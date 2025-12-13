# services/sbdd_generation_service/main.py

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from services.sbdd_generation_service.routes.sbdd_molecules_stream import router as molecule_stream_router

app = FastAPI(title="sbdd_generation_service_api")

# === ADD CORS MIDDLEWARE FIRST ===
origins = ["*"]  # For development only! Change to specific domains in production

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# === THEN INCLUDE ROUTERS ===
app.include_router(molecule_stream_router)

# === HEALTH ENDPOINTS ===
@app.get("/sbdd_generation_service/health")
def health():
    return {"status": "ok", "message": "sbdd_generation_service_api running"}

@app.get("/health")
def health_simple():
    return {"status": "ok"}