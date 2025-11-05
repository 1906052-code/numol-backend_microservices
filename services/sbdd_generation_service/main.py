from fastapi import FastAPI
# Import the new router



app = FastAPI(title="/sbdd_generation_service/ Service")

# Include the new router with a prefix


@app.get("/sbdd_generation_service/health")
def root():
    return {"message": "sbdd_generation_service Service is healthy and running!"}