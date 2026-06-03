import json
import os
import signal
import subprocess
import sys
import time
import pika

from config import RABBITMQ_HOST, EXCHANGE_PLANS, EXCHANGE_AUDIT
from kb import KnowledgeBase


class Executor:
    def __init__(self):
        self.kb = KnowledgeBase()
        self.worker_processes = {}

        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        self.channel = self.connection.channel()

        self.channel.exchange_declare(exchange=EXCHANGE_PLANS, exchange_type="fanout", durable=True)
        self.channel.exchange_declare(exchange=EXCHANGE_AUDIT, exchange_type="fanout", durable=True)

        result = self.channel.queue_declare(queue="", exclusive=True)
        self.queue_name = result.method.queue
        self.channel.queue_bind(exchange=EXCHANGE_PLANS, queue=self.queue_name)

    def _register_existing_workers(self):
        for proc in list(self.worker_processes.values()):
            if proc.poll() is None:
                self.kb.register_worker(proc.pid, str(time.time()))

    def _spawn_worker(self, worker_id):
        worker_script = os.path.join(os.path.dirname(__file__), "worker.py")
        proc = subprocess.Popen(
            [sys.executable, worker_script, "--id", worker_id],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.worker_processes[worker_id] = proc
        pid = proc.pid
        self.kb.register_worker(pid, str(time.time()))

        print(f"[executor] Worker {worker_id} iniciado (PID={pid})")
        return pid

    def _kill_worker(self, pid):
        try:
            os.kill(pid, signal.SIGTERM)
            for wid, proc in list(self.worker_processes.items()):
                if proc.pid == pid:
                    del self.worker_processes[wid]
                    break
            self.kb.unregister_worker(pid)

            print(f"[executor] Worker PID={pid} finalizado")
        except ProcessLookupError:
            self.kb.unregister_worker(pid)
            print(f"[executor] Worker PID={pid} já não existe")

    def execute_plan(self, plan):
        before = self.kb.get_active_workers()

        if plan["action"] == "SCALE_UP":
            delta = plan["workers_delta"]
            for i in range(delta):
                wid = f"w_{int(time.time())}_{i}"
                self._spawn_worker(wid)

        elif plan["action"] == "SCALE_DOWN":
            idle_pids = plan.get("idle_pids", [])
            if not idle_pids:
                pid = self.kb.get_oldest_idle_pid()
                if pid:
                    idle_pids = [pid]

            for pid in idle_pids:
                self._kill_worker(pid)

        after = self.kb.get_active_workers()
        ts = str(time.time())

        if plan["action"] in ("SCALE_UP", "SCALE_DOWN"):
            self.kb.record_decision(
                plan["action"],
                plan["justification"],
                before,
                after,
                ts,
            )
            self.kb.set_state("last_action", plan["action"])
            self.kb.set_state("last_action_timestamp", ts)
            self.kb.set_state("active_workers", str(after))

            audit = {
                "action": plan["action"],
                "workers_before": before,
                "workers_after": after,
                "justification": plan["justification"],
                "timestamp": ts,
            }
            self.channel.basic_publish(
                exchange=EXCHANGE_AUDIT,
                routing_key="",
                body=json.dumps(audit, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(content_type="application/json"),
            )

        print(f"[executor] {plan['action']:20s} {before} → {after} workers | {plan['justification']}")

    def run(self):
        self._register_existing_workers()
        print(f"[executor] Aguardando planos em '{EXCHANGE_PLANS}'...")

        def callback(ch, method, properties, body):
            try:
                plan = json.loads(body.decode("utf-8"))
                self.execute_plan(plan)
            except Exception as e:
                print(f"[executor] Erro: {e}")
            ch.basic_ack(delivery_tag=method.delivery_tag)

        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback)

        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self._cleanup_workers()
            self.connection.close()

    def _cleanup_workers(self):
        for wid, proc in list(self.worker_processes.items()):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()


if __name__ == "__main__":
    Executor().run()