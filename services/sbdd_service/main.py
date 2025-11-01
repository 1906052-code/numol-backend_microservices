from fastapi import FastAPI
# Import the new router
from routes.uploadSBD import router as uploadsbd_router


app = FastAPI(title="SBDD Service")

# Include the new router with a prefix
app.include_router(uploadsbd_router, prefix="/sbdd", tags=["SBDD"])


@app.get("/sbdd-service/health")
def root():
    return {"message": "sbdd Service is health and running!"}
