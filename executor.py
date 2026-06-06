import json, os, signal, subprocess, sys, time, pika
from config import RABBITMQ_HOST, EXCHANGE_PLANS, EXCHANGE_AUDIT
from kb import KnowledgeBase

class Executor:
    def __init__(self):
        self.kb = KnowledgeBase()
        self.worker_processes = {}
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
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
        
        # ✅ CORREÇÃO: Logs unificados no terminal do Git Bash!
        proc = subprocess.Popen(
            [sys.executable, "-u", worker_script, "--id", worker_id],
            stdout=sys.stdout,
            stderr=sys.stderr
        )
        self.worker_processes[worker_id] = proc

    def execute_plan(self, plan):
        action = plan["action"]
        justification = plan["justification"]
        workers_delta = plan.get("workers_delta", 0)
        before = self.kb.get_active_workers()
        ts = str(time.time())

        if action == "SCALE_UP":
            for i in range(workers_delta):
                self._spawn_worker(f"w_{int(time.time())}_{i}")

        elif action == "SCALE_DOWN":
            idle_pids = plan.get("idle_pids", [])
            if not idle_pids:
                oldest_pid = self.kb.get_oldest_idle_pid()
                if oldest_pid: idle_pids = [oldest_pid]
            for pid in idle_pids[:abs(workers_delta)]:
                try:
                    if os.name == 'nt':
                        subprocess.call(['taskkill', '/F', '/T', '/PID', str(pid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    else:
                        os.kill(int(pid), signal.SIGTERM)
                except Exception: pass
                finally:
                    self.kb.unregister_worker(pid)

        after = self.kb.get_active_workers()

        if action != "STABILIZE":
            self.kb.record_decision(action, justification, before, after, ts)
            self.kb.set_state("active_workers", str(after))
            audit = {"action": action, "justification": justification, "workers_before": before, "workers_after": after, "timestamp": ts}
            self.channel.basic_publish(exchange=EXCHANGE_AUDIT, routing_key="", body=json.dumps(audit).encode("utf-8"))

        print(f"[executor] {action:20s} {before} → {after} workers | {justification}")

    def run(self):
        self._register_existing_workers()
        print(f"[executor] Aguardando planos em '{EXCHANGE_PLANS}'...")
        def callback(ch, method, properties, body):
            try:
                self.execute_plan(json.loads(body.decode("utf-8")))
            except Exception as e: print(f"[executor] Erro: {e}")
            ch.basic_ack(delivery_tag=method.delivery_tag)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback)
        try: self.channel.start_consuming()
        except KeyboardInterrupt: pass
        finally:
            self._cleanup_workers()
            self.connection.close()

    def _cleanup_workers(self):
        for wid, proc in list(self.worker_processes.items()):
            if proc.poll() is None:
                try:
                    if os.name == 'nt': subprocess.call(['taskkill', '/F', '/T', '/PID', str(proc.pid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    else: proc.terminate()
                except: pass

if __name__ == "__main__":
    Executor().run()