# services/sbdd_generation_service/events/final_checkpoint_consumer.py

import json
import time
import uuid
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from services.sbdd_generation_service.core.sbdd_generate_molecules import sbdd_molecule_gen



def start_kafka_listener():
    print("[SBDD_GENERATION] Starting Kafka listener — WILL RUN FOREVER")

    while True:  # Outer restart loop
        consumer = None
        try:
            consumer = KafkaConsumer(
                "sbdd.final.checkpoint",
                bootstrap_servers=["kafka:9092"],
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        # Kafka says: # "Oh, this is a brand-new consumer group I've never seen before → give it ALL messages from the beginning of time"
                # auto_offset_reset="earliest",
         # Kafka says: # "Oh, this is a brand-new consumer group I've never seen before → give it ALL messages from the beginning of time"

                # enable_auto_commit=True,
                # Kafka says: # "Oh, this is a brand-new consumer group I've never seen before → give it ALL messages from the beginning of time"
                # group_id=f"sbdd_gen_{uuid.uuid4()}",   # fresh group every start → always reads all messages
                # Kafka says: # "Oh, this is a brand-new consumer group I've never seen before → give it ALL messages from the beginning of time"
                group_id="sbdd-generation-prod-v2",
                auto_offset_reset="latest",
                enable_auto_commit=False,
                consumer_timeout_ms=1000,              # poll() returns after 1s if no message
                fetch_max_wait_ms=500,
                heartbeat_interval_ms=3000,
                session_timeout_ms=30000,
                # max_poll_records=10,
                max_poll_records=1,
            )
            print("[KAFKA] Connected! Listening for final checkpoint events...")

            # THIS IS THE REAL NEVER-ENDING LOOP
            while True:
                msg_pack = consumer.poll(timeout_ms=1000)  # returns dict or empty
                if not msg_pack:  # no messages this second → just continue
                    continue

                for tp, messages in msg_pack.items():
                    for message in messages:
                        print("\n" + "="*70)
                        print(f"\n{'='*40} FINAL CHECKPOINT EVENT RECEIVED FROM PRODUCER {'='*40}")
                        print("="*70)
                        data = message.value
                        print(f"JOB ID        : {data.get('job_id')}")
                        print(f"EXPERIMENT ID : {data.get('experiment_id')}")
                        print(f"STATUS        : {data.get('status', 'N/A')}")
                        print(f"CHECKPOINT    : {data.get('checkpoint', 'N/A')}")
                        print(f"TIMESTAMP     : {data.get('timestamp')}")
                        print("-"*70)

                        try:
                            sbdd_molecule_gen(
                                data.get("job_id"),
                                data.get("experiment_id"),
                                data.get("final_state")
                            )
                            print(f"[SUCCESS] Molecule generation triggered for job {data.get('job_id')}")
                            consumer.commit()                                          # ← ADD THIS LINE
                            print(f"[KAFKA] Offset committed for job {data.get('job_id')}")
                        except Exception as e:
                            print(f"[ERROR] Failed to start molecule gen: {e}")

        except NoBrokersAvailable:
            print("[KAFKA] No broker available — retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[FATAL] Consumer error: {e} — restarting in 5s...")
            time.sleep(5)
        finally:
            if consumer:
                try:
                    consumer.close()
                except:
                    pass


if __name__ == "__main__":
    start_kafka_listener()










