import json
import asyncio
from kafka import KafkaProducer
from datetime import datetime
import threading

# -----------------------------------------
#   Create Producer (Singleton)
# -----------------------------------------
# Initialize the producer globally
# -----------------------------------------
#   Lazy Singleton Producer
# -----------------------------------------
_producer = None
_lock = threading.Lock()

def get_producer():
    global _producer
    if _producer is None:
        with _lock:
            if _producer is None:  # Double-check
                print(f"[{datetime.now()}] [KAFKA PRODUCER] Initializing producer (bootstrap: kafka:9092)")
                _producer = KafkaProducer(
                    bootstrap_servers=["kafka:9092"],
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    retries=5,
                    acks="all",
                    request_timeout_ms=5000,
                    api_version_auto_timeout_ms=5000
                )
                print(f"[{datetime.now()}] [KAFKA PRODUCER] Producer ready!")
    return _producer

def _send_sync(topic: str, message: dict):
    """
    Internal synchronous function to handle the blocking send/flush.
    """
    try:
        producer = get_producer()
        future = producer.send(topic, message)
        # flush() is blocking, so we run this whole function in a thread
        producer.flush() 
        record_metadata = future.get(timeout=10)
        print(f"[{datetime.now()}] [KAFKA PRODUCER] ✔ Sent to {topic} | Partition: {record_metadata.partition} | Offset: {record_metadata.offset}")
    except Exception as e:
        print(f"[{datetime.now()}] [KAFKA PRODUCER] ❌ Sync Send Error: {e}")
        raise e

# -----------------------------------------
#   Public Async Function
# -----------------------------------------
async def send_kafka_message(topic: str, message: dict):
    """
    Async wrapper that runs the blocking Kafka call in a separate thread.
    """
    loop = asyncio.get_event_loop()
    try:
        print(f"[{datetime.now()}] [KAFKA PRODUCER] ⏳ Attempting to send message to '{topic}'...")
        # run_in_executor(None, ...) uses the default ThreadPoolExecutor
        await loop.run_in_executor(None, _send_sync, topic, message)
    except Exception as e:
        print(f"[{datetime.now()}] [KAFKA PRODUCER] ❌ Failed sending to topic '{topic}'. Error: {e}")
        raise e

