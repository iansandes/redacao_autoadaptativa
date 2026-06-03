import json
import os
import random
import signal
import sys
import time
import uuid

import pika

from config import (
    RABBITMQ_HOST,
    QUEUE_SUBMISSIONS,
    QUEUE_RESULTS,
    WORKER_SIM_MIN_TIME,
    WORKER_SIM_MAX_TIME,
    WORKER_ERROR_RATE,
)
from kb import KnowledgeBase


class Worker:
    def __init__(self, worker_id=None):
        self.worker_id = worker_id or str(uuid.uuid4())[:8]
        self.pid = os.getpid()
        self.running = True
        self.connection = None

        signal.signal(signal.SIGTERM, self._handle_signal)
        signal.signal(signal.SIGINT, self._handle_signal)

    def _handle_signal(self, signum, frame):
        print(f"\n[worker {self.worker_id}] Recebido {signal.Signals(signum).name}. Encerrando...")
        self.running = False

    def _mock_correction(self, essay):
        delay = round(random.uniform(WORKER_SIM_MIN_TIME, WORKER_SIM_MAX_TIME), 2)
        time.sleep(delay)

        has_error = random.random() < WORKER_ERROR_RATE

        if has_error:
            return {
                "id": essay["id"],
                "worker_id": self.worker_id,
                "erro": True,
                "tipo_erro": random.choice(["timeout", "parse_error"]),
                "tempo": delay,
            }

        nota = round(random.uniform(400, 1000), 1)
        return {
            "id": essay["id"],
            "worker_id": self.worker_id,
            "erro": False,
            "nota": nota,
            "competencias": {
                "c1": round(nota * 0.2, 1),
                "c2": round(nota * 0.2, 1),
                "c3": round(nota * 0.2, 1),
                "c4": round(nota * 0.2, 1),
                "c5": round(nota * 0.2, 1),
            },
            "tempo": delay,
        }

    def _publish_result(self, channel, result):
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_RESULTS,
            body=json.dumps(result, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2, content_type="application/json"
            ),
        )

    def _publish_heartbeat(self, channel):
        heartbeat = {
            "worker_id": self.worker_id,
            "pid": self.pid,
            "status": "alive",
            "timestamp": time.time(),
        }
        channel.basic_publish(
            exchange="",
            routing_key="worker_heartbeats",
            body=json.dumps(heartbeat).encode("utf-8"),
            properties=pika.BasicProperties(delivery_mode=1),
        )

    def start(self):
        self.kb = KnowledgeBase()

        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        channel = self.connection.channel()

        channel.queue_declare(queue=QUEUE_SUBMISSIONS, durable=True)
        channel.queue_declare(queue=QUEUE_RESULTS, durable=True)

        channel.basic_qos(prefetch_count=1)

        self.kb.register_worker(self.pid, str(time.time()))
        print(f"[worker {self.worker_id}] PID={self.pid} registrado na KB, aguardando redações...")

        def callback(ch, method, properties, body):
            if not self.running:
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                return

            try:
                essay = json.loads(body.decode("utf-8"))
                print(f"\n[worker {self.worker_id}] >>> Recebida: {essay.get('aluno', '?')} [{essay['id'][:8]}]")
                self.kb.update_worker_status(self.pid, "working", str(time.time()))

                result = self._mock_correction(essay)

                self.kb.update_worker_status(
                    self.pid, "idle", str(time.time()),
                    delta_time=result["tempo"], error=result["erro"]
                )

                if result["erro"]:
                    print(f"[worker {self.worker_id}]    ERRO: {result['tipo_erro']} ({result['tempo']}s)")
                else:
                    print(f"[worker {self.worker_id}]    OK: nota {result['nota']} em {result['tempo']}s")

                self._publish_result(ch, result)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            except json.JSONDecodeError as e:
                print(f"[worker {self.worker_id}] Erro decode: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            except Exception as e:
                print(f"[worker {self.worker_id}] Erro: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

        channel.basic_consume(queue=QUEUE_SUBMISSIONS, on_message_callback=callback)

        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self.kb.unregister_worker(self.pid)
            print(f"[worker {self.worker_id}] Removido da KB.")
            if self.connection and self.connection.is_open:
                self.connection.close()
            print(f"[worker {self.worker_id}] Encerrado.")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=str, default=None, help="ID do worker")
    args = parser.parse_args()

    worker = Worker(worker_id=args.id)
    worker.start()