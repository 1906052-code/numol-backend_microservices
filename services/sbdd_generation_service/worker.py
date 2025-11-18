# services/sbdd_generation_service/worker.py

import sys
print("--- SBDD WORKER DEBUG: Python interpreter started worker.py ---")

# Import the existing, correct consumer logic
from events.final_checkpoint_consumer import start_kafka_listener

# This runs the consumer in the main thread (PID 1) of the container.
if __name__ == "__main__":
    print("[SBDD_GENERATION WORKER] Starting dedicated Kafka listener...")
    try:
        # Calls the function that loops and polls Kafka indefinitely
        start_kafka_listener() 
    except KeyboardInterrupt:
        print("\n[WORKER] Exiting consumer worker.")
        sys.exit(0)