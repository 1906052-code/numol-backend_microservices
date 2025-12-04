from fastapi import FastAPI
# Import the new router
from routes.uploadSBD import router as uploadsbd_router
from routes.trainSBD import router as trainsbd_router
# from routes.trainSBD import poll_checkpoints


app = FastAPI(title="SBDD Service")

# Include the new router with a prefix
app.include_router(uploadsbd_router, prefix="/sbdd", tags=["SBDD"])
app.include_router(trainsbd_router, prefix='/train', tags=["train"])



@app.get("/sbdd-service/health")
def root():
    return {"message": "sbdd Service is health and running!"}


@app.get("/health")
def health():
    return {"status": "ok"}