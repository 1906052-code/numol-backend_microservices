from fastapi import FastAPI

app = FastAPI(title="Predictor sbdd Service")


@app.get("/sbddPredictor-service/health")
def root():
    return {"message": "Predictor sbdd Service is running!"}


