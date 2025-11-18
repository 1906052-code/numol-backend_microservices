# services/sbdd_generation_service/events/final_checkpoint_consumer.py

import json
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

def start_kafka_listener():
    print("[SBDD_GENERATION] Starting Kafka listener...")

    # Retry until Kafka is available
    while True:
        try:
            print("[KAFKA] Trying to connect to broker...")
            consumer = KafkaConsumer(
                "sbdd.final.checkpoint",
                bootstrap_servers=["kafka:9092"], # Correct broker address inside the Docker network
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                group_id="sbdd_generation_group_v2",
            )
            print("[KAFKA] Connected!")
            break
        except NoBrokersAvailable:
            print("[KAFKA] Broker not available. Retrying...")
            time.sleep(2)

    print("[KAFKA] 🟢 Listening for final checkpoint events...")
    for msg in consumer:
        # This is where the event processing happens
        print("\n============ FINAL EVENT RECEIVED ============")
        print("JOB ID       :", msg.value.get("job_id"))
        print("STATUS       :", msg.value.get("status"))
        print("TIMESTAMP    :", msg.value.get("timestamp"))
        print("FINAL STATE  :", json.dumps(msg.value.get("final_state", {}), indent=4))
        print("==============================================\n")