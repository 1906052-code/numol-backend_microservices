# services/sbdd_generation_service/events/final_checkpoint_consumer.py

import json
import time
import uuid
from threading import Thread
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from kafka import TopicPartition
from kafka.structs import OffsetAndMetadata

from services.sbdd_generation_service.core.sbdd_generate_molecules import sbdd_molecule_gen

# -------------------------------------------------------------
# BACKGROUND WORKER (Runs long SBDD generation WITHOUT blocking)
# -------------------------------------------------------------
def background_generate(data, consumer, message):
    try:
        sbdd_molecule_gen(
            data.get("job_id"),
            data.get("experiment_id"),
            data.get("final_state")
        )

        print(f"[SUCCESS] Molecule generation completed for job {data.get('job_id')}")

        # EXACTLY-ONCE: commit offset AFTER job is safely started
        tp = TopicPartition(message.topic, message.partition)
        offset_meta = OffsetAndMetadata(message.offset + 1, None, None)
        consumer.commit({tp: message.offset + 1})

        print(f"[KAFKA] Offset committed for job {data.get('job_id')}")

    except Exception as e:
        print(f"[ERROR] Background generation failed: {e}")
        import traceback
        traceback.print_exc()


def start_kafka_listener():
    print("[SBDD_GENERATION] Starting Kafka listener — WILL RUN FOREVER")

    while True:  # Outer restart loop
        consumer = None
        try:
            consumer = KafkaConsumer(
                "sbdd.final.checkpoint",
                bootstrap_servers=["kafka:9092"],
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),

                group_id="sbdd-generation-prod-v3",   # FIXED GROUP ID
                auto_offset_reset="latest",

                enable_auto_commit=False,             # manual commit
                max_poll_records=1,

                # IMPORTANT FOR LONG JOBS (lets job run for 5–6 hours)
                max_poll_interval_ms=6 * 60 * 60 * 1000,  # 6 HOURS

                # Heartbeats keep consumer alive
                heartbeat_interval_ms=3000,
                session_timeout_ms=30000,

                consumer_timeout_ms=1000,
                fetch_max_wait_ms=500,
            )

            print("[KAFKA] Connected! Ready for final checkpoint events...")

            while True:
                msg_pack = consumer.poll(timeout_ms=1000)
                if not msg_pack:
                    continue

                for tp, messages in msg_pack.items():
                    for message in messages:
                        data = message.value

                        print("\n" + "="*40)
                        print("🎯 FINAL CHECKPOINT EVENT RECEIVED FROM PRODUCER")
                        print("="*40)
                        print(json.dumps(data, indent=2))
                        print("="*40)

                        # -------------------------------------------------------------
                        # Start generation in a NEW THREAD (safe for 50+ minutes)
                        # -------------------------------------------------------------
                        worker = Thread(
                            target=background_generate,
                            args=(data, consumer, message),
                            daemon=True
                        )
                        worker.start()

                        print(f"[THREAD] Background worker started for job: {data.get('job_id')}\n")

        except NoBrokersAvailable:
            print("[KAFKA] No broker available — retrying in 5s...")
            time.sleep(5)

        except Exception as e:
            print(f"[FATAL] Consumer crashed: {e} — restarting in 5s...")
            time.sleep(5)

        finally:
            if consumer:
                try:
                    consumer.close()
                except:
                    pass


if __name__ == "__main__":
    start_kafka_listener()
