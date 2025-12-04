# services/sbdd_generation_service/main.py

from fastapi import FastAPI
# Removed: from threading import Thread
# Removed: from events.final_checkpoint_consumer import start_kafka_listener

app = FastAPI(title="sbdd_generation_service_api")


# -----------------------------
#  HEALTH CHECK ENDPOINT (Remains the same)
# -----------------------------
# Removed the startup_event function that started the consumer thread.

@app.get("/sbdd_generation_service/health")
def health():
    return {
        "status": "ok",
        "service": "sbdd_generation_service_api is running and returning the response!!!",
        "message": "API Service is healthy."
    }

@app.get("/health")
def health():
    return {"status": "ok"}