from fastapi import FastAPI
# Import the new router



app = FastAPI(title="Z Service")

# Include the new router with a prefix


@app.get("/service-z/health")
def root():
    return {"message": "z Service is health and running!"}