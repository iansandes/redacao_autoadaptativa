import json
import os
import time
import uuid

import pika

from config import RABBITMQ_HOST, QUEUE_SUBMISSIONS


def wait_rabbitmq():
    max_retries = 20
    for attempt in range(max_retries):
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
            connection.close()
            return
        except pika.exceptions.AMQPConnectionError:
            print(f"[producer] Aguardando RabbitMQ ({attempt+1}/{max_retries})...")
            time.sleep(3)
    raise RuntimeError("Não foi possível conectar ao RabbitMQ")


def send_messages(count=20, delay=0.5):
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_SUBMISSIONS, durable=True)

    print(f"[producer] Enviando {count} redações simuladas...")

    for i in range(1, count + 1):
        essay = {
            "id": str(uuid.uuid4()),
            "aluno": f"Aluno_{i:03d}",
            "texto": f"Redação simulada número {i}. Texto simples para teste do fluxo de correção.",
        }
        body = json.dumps(essay, ensure_ascii=False)
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_SUBMISSIONS,
            body=body.encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2, content_type="application/json"
            ),
        )
        print(f"  [{i:02d}] {essay['aluno']} [{essay['id'][:8]}...]")
        time.sleep(delay)

    connection.close()
    print(f"[producer] {count} redações enviadas.")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=20, help="Número de mensagens")
    parser.add_argument("--delay", type=float, default=0.5, help="Intervalo entre envios (s)")
    parser.add_argument("--peak", action="store_true", help="Modo pico: 100 mensagens a 0.5s")
    args = parser.parse_args()

    if args.peak:
        args.count = 100
        args.delay = 0.5

    wait_rabbitmq()
    send_messages(args.count, args.delay)