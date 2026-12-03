import json
import os
import time

from confluent_kafka import Consumer, Producer
from langgraph.checkpoint.postgres import PostgresSaver
from prometheus_client import start_http_server

from services.agents.resilient_agent import builder, run_task, DB_URI
from services.metrics import (
    TASKS_COMPLETED,
    TASKS_DEAD_LETTERED,
    TASK_ATTEMPT_FAILURES,
    TASK_END_TO_END,
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))
MAX_ATTEMPTS = 3
DLQ_TOPIC = "agent-tasks-dlq"

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "ares-agents",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "session.timeout.ms": 10000,
    "heartbeat.interval.ms": 3000,
    "partition.assignment.strategy": "cooperative-sticky",
})
consumer.subscribe(["agent-tasks"])

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def send_to_dlq(data: dict, error: Exception):
    message = {**data, "error": str(error), "attempts": MAX_ATTEMPTS}
    producer.produce(DLQ_TOPIC, key=data["task_id"], value=json.dumps(message))
    producer.flush()
    TASKS_DEAD_LETTERED.inc()
    print(f"Sent {data['task_id']} to dead-letter queue")


def process(graph, data: dict):
    last_error = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return run_task(graph, data["task_id"], data["task"])
        except Exception as e:
            last_error = e
            TASK_ATTEMPT_FAILURES.inc()
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed for {data['task_id']}: {e}")
            if attempt < MAX_ATTEMPTS:
                time.sleep(5 * attempt)
    send_to_dlq(data, last_error)
    return None


start_http_server(METRICS_PORT)  # serves /metrics for Prometheus

with PostgresSaver.from_conn_string(DB_URI) as checkpointer:
    checkpointer.setup()
    graph = builder.compile(checkpointer=checkpointer)
    print(f"Worker waiting for tasks... (metrics on :{METRICS_PORT})")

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
                TASKS_COMPLETED.inc()
                if "created_at" in data:
                    TASK_END_TO_END.observe(time.time() - data["created_at"])
                print(f"Finished {data['task_id']}: {result['completed_steps']}")

            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()