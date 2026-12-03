import json
import time

from confluent_kafka import Consumer, Producer
from langgraph.checkpoint.postgres import PostgresSaver

from services.agents.resilient_agent import builder, run_task, DB_URI
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

MAX_ATTEMPTS = 3
DLQ_TOPIC = "agent-tasks-dlq"


consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "ares-agents",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe(["agent-tasks"])

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def send_to_dlq(data: dict, error: Exception):
    message = {**data, "error": str(error), "attempts": MAX_ATTEMPTS}
    producer.produce(DLQ_TOPIC, key=data["task_id"], value=json.dumps(message))
    producer.flush()
    print(f"Sent {data['task_id']} to dead-letter queue")


def process(graph, data: dict):
    last_error = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return run_task(graph, data["task_id"], data["task"])
        except Exception as e:
            last_error = e
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed for {data['task_id']}: {e}")
            if attempt < MAX_ATTEMPTS:
                time.sleep(5 * attempt)  # back off: 5s, then 10s
    send_to_dlq(data, last_error)
    return None


with PostgresSaver.from_conn_string(DB_URI) as checkpointer:
    checkpointer.setup()
    graph = builder.compile(checkpointer=checkpointer)
    print("Worker waiting for tasks...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("Kafka error:", msg.error())
                continue

            data = json.loads(msg.value())
            result = process(graph, data)
            if result:
                print(f"Finished {data['task_id']}: {result['completed_steps']}")

            # Commit either way: the task either finished or is safely in the DLQ
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()