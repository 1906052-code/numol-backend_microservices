import json
from kafka import KafkaConsumer
from datetime import datetime

def start_kafka_listener():
    consumer = KafkaConsumer(
        "sbdd.final.checkpoint",
        bootstrap_servers=["kafka:9092"],
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="sbdd_generation_group"
    )

    print("[KAFKA] 🟢 Listening for final checkpoint events...")

    for msg in consumer:
        
        data = msg.value

        print("\n============ FINAL EVENT RECEIVED ============")
        print("JOB ID       :", data.get("job_id"))
        print("STATUS       :", data.get("status"))
        print("TIMESTAMP    :", data.get("timestamp"))
    
        final = data.get("final_state", {})
        print("FINAL STATE  :", json.dumps(final, indent=4))
        print("==============================================\n")


