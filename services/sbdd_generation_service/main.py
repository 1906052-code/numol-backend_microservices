from fastapi import FastAPI
from threading import Thread

# Import Kafka listener
from events.final_checkpoint_consumer import start_kafka_listener

app = FastAPI(title="sbdd_generation_service")


# -----------------------------
#  START KAFKA LISTENER ON STARTUP
# -----------------------------
@app.on_event("startup")
def startup_event():
    print("[SBDD_GENERATION] Starting Kafka listener...")
    Thread(target=start_kafka_listener, daemon=True).start()


# -----------------------------
#  HEALTH CHECK ENDPOINT
# -----------------------------
@app.get("/sbdd_generation_service/health")
def health():
    return {
        "status": "ok",
        "service": "sbdd_generation_service",
        "message": "Service is healthy and Kafka consumer is running!"
    }
