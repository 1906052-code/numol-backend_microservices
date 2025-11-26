"""
worker.py

Entry point for sbdd_generation_service worker.

This:
1. Tests MinIO raw client import (no SDK)
2. Sets Python path correctly
3. Starts Kafka consumer loop
"""

import sys
import os

print("=== STARTING RAW MINIO TEST ===")
try:
    # Only tests import, does not call the function
    from services.sbdd_generation_service.core.minio_raw import minio_download
    print("[MINIO RAW] OK:", minio_download)
except Exception as e:
    print("[MINIO RAW] FAILED:", e)
print("=== RAW MINIO TEST COMPLETE ===")

# Add project root to Python path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
print("PYTHONPATH:", sys.path[:3])
print("--- SBDD GENERATION WORKER STARTING ---")
print("CWD:", os.getcwd())

# Import Kafka consumer AFTER MinIO test
try:
    from events.final_checkpoint_consumer import start_kafka_listener
    print("[WORKER] Kafka listener loaded successfully")
except Exception as e:
    print("[WORKER] Kafka listener import FAILED:", e)
    sys.exit(1)

# Start Kafka listener
if __name__ == "__main__":
    print("[WORKER] Kafka listener running")
    try:
        start_kafka_listener()
    except KeyboardInterrupt:
        print("[WORKER] Stopped manually.")
    except Exception as e:
        print("[WORKER] Fatal error:", e)
        raise
