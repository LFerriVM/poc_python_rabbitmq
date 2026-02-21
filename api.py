import json
import random
import threading
import time
from typing import List, Dict

import pika
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI()

RABBIT_HOST = "172.31.32.1"
RABBIT_PORT = 5672
RABBIT_USER = "guest"
RABBIT_PASS = "guest"

QUEUE_NAME = "teste_queue"

valores_globais: List[Dict] = []


class ReqPayload(BaseModel):
    id: str
    item1: str
    item2: str
    dict1: Dict[str, str]

def create_connection() -> pika.BlockingConnection:
    credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    params = pika.ConnectionParameters(
        host=RABBIT_HOST,
        port=RABBIT_PORT,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    return pika.BlockingConnection(params)

def ensure_queue(channel: pika.channel.Channel) -> None:
    channel.queue_declare(queue=QUEUE_NAME, durable=True)

def rabbit_publish(payload: ReqPayload) -> None:
    body_dict = payload.model_dump(mode="json")
    body_bytes = json.dumps(body_dict).encode("utf-8")

    conn = create_connection()
    try:
        ch = conn.channel()
        ensure_queue(ch)

        props = pika.BasicProperties(
            content_type="application/json",
            content_encoding="utf-8",
            correlation_id=payload.id,   
            delivery_mode=2,             
        )

        ch.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=body_bytes,
            properties=props,
        )
    finally:
        conn.close()

def rabbit_consumer() -> None:
    conn = create_connection()
    ch = conn.channel()
    ensure_queue(ch)

    ch.basic_qos(prefetch_count=1)

    def on_message(channel, method, properties, body: bytes):
        try:
            value = json.loads(body.decode("utf-8"))
            valores_globais.append(value)
            print(f"Receiver: {value} (correlation_id={properties.correlation_id})")

            time.sleep(2)
            print("dormiu")
            time.sleep(2)

            channel.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"Erro processando msg: {e}")
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    ch.basic_consume(queue=QUEUE_NAME, on_message_callback=on_message, auto_ack=False)
    ch.start_consuming()

thread = threading.Thread(target=rabbit_consumer, daemon=True)
thread.start()

@app.get("/")
def get_all():
    return valores_globais

@app.post("/refine")
def post_refine(item: ReqPayload):
    rabbit_publish(item)
    return {"itemId": str(random.randint(1, 10000)), "status": "pending"}