# services/sbdd_generation_service/worker.py

import sys
import os
from events.final_checkpoint_consumer import start_kafka_listener


# Add the project root to Python path (important in Docker)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

print("--- SBDD GENERATION WORKER STARTING ---")
print(f"Python path: {sys.path[:2]}")
print(f"Current working directory: {os.getcwd()}")

# try:
# from events.final_checkpoint_consumer import start_kafka_listener
#     print("[WORKER] Successfully imported start_kafka_listener")
# except Exception as e:
#     print(f"[WORKER] FAILED to import: {e}")
#     sys.exit(1)

if __name__ == "__main__":
    print("[SBDD_GENERATION_WORKER] Launching Kafka listener — this container will NEVER exit")
    try:
        start_kafka_listener()  # ← This blocks forever
    except KeyboardInterrupt:
        print("\n[WORKER] Shut down by user")
    except Exception as e:
        print(f"[WORKER] Fatal error: {e}")
        raise