# services/sbdd_generation_service/events/final_checkpoint_consumer.py

import json
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from services.sbdd_generation_service.core.sbdd_generate_molecules import sbdd_molecule_gen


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
                group_id="sbdd_generation_group_v3_debugging",
            )
            print("[KAFKA] Connected!")
            break
        except NoBrokersAvailable:
            print("[KAFKA] Broker not available. Retrying...")
            time.sleep(2)

    print("[KAFKA] 🟢  for final checkpoint events...")
    for msg in consumer:
        # This is where the event processing happens
        print("\n============ FINAL EVENT RECEIVED ============")
        print("JOB ID       :", msg.value.get("job_id"))
        print("experiment ID :", msg.value.get("experiment_id"))
        print("STATUS       :", msg.value.get("status"))
        print("TIMESTAMP    :", msg.value.get("timestamp"))
        print("FINAL STATE  :", json.dumps(msg.value.get("final_state", {}), indent=4))
        print("==============================================\n")

        job_id = msg.value.get("job_id")
        experiment_id = msg.value.get("experiment_id")
        final_state = msg.value.get("final_state", {})


                # --- CORE LOGIC CALL ---
        try:
            sbdd_molecule_gen(job_id,experiment_id, final_state)
            print(f"[KAFKA] Successfully processed and generated data for Job: {job_id}")
            print(f"[KAFKA] Successfully processed and generated data for Job: {experiment_id}")
            consumer.commit() # Commit the offset only after successful processing
        except Exception as e:
            # Log the error, do NOT commit the offset so the message can be retried later
            print(f"[ERROR] Failed to process Job {job_id}: {e}")
            # Optionally, implement a dead-letter queue here
    
