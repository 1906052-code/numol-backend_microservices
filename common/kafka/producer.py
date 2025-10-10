import os, json, asyncio
from aiokafka import AIOKafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_BROKER", "kafka:9092")

async def get_kafka_producer():
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    await producer.start()
    return producer

async def send_kafka_message(topic: str, message: dict):
    producer = await get_kafka_producer()
    try:
        await producer.send_and_wait(topic, message)
        print(f"📤 Sent message to topic {topic}: {message}")
    finally:
        await producer.stop()
