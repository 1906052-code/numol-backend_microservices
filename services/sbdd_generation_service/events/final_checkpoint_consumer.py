import json
from kafka import KafkaConsumer
from datetime import datetime

def start_kafka_listener():
    consumer = KafkaConsumer(
        "sbdd.final.checkpoint",
        bootstrap_servers=["10.10.110.21:9092"],
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="sbdd_generation_group"
    )

    print("[KAFKA] 🟢 Listening for final checkpoint events...")

    for msg in consumer:
        data = msg.value
        job_id = data.get("job_id")

        print(
            f"""
===============================
🔥 EVENT RECEIVED BY SBDD_GENERATION
Job ID: {job_id}
Status: {data.get('status')}
Checkpoint: {data.get('checkpoint')}
Timestamp: {data.get('timestamp')}
===============================
            """
        )

        # 🔥 Now trigger the generation task
        trigger_generation(job_id)
