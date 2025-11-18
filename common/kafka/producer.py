import json
from kafka import KafkaProducer

# -----------------------------------------
#   Create Producer (Singleton)
# -----------------------------------------
producer = KafkaProducer(
    bootstrap_servers=["kafka:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=5,
    acks="all",
)

# -----------------------------------------
#   Public Function Used by All Services
# -----------------------------------------
async def send_kafka_message(topic: str, message: dict):
    """
    Sends a JSON message to the specified Kafka topic.
    Used by sbdd_service, project_service, user_service, etc.
    """
    try:
        producer.send(topic, message)
        producer.flush()   # ensure immediate delivery
        print(f"[KAFKA PRODUCER] ✔ Sent message to topic '{topic}': {message}")
    except Exception as e:
        print(f"[KAFKA PRODUCER] ❌ Failed sending to topic '{topic}'. Error: {e}")
        raise e
