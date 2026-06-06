import json
import time
import pika

from config import (
    RABBITMQ_HOST,
    QUEUE_SUBMISSIONS,
    QUEUE_RESULTS,
    EXCHANGE_METRICS,
    MONITOR_INTERVAL,
)
from kb import KnowledgeBase

class Monitor:
    def __init__(self):
        self.kb = KnowledgeBase()
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        self.channel = self.connection.channel()

        self.channel.exchange_declare(exchange=EXCHANGE_METRICS, exchange_type="fanout", durable=True)
        self.channel.queue_declare(queue=QUEUE_RESULTS, durable=True)
        # 🟢 NOVA FILA: Exclusiva para o Painel Streamlit
        self.channel.queue_declare(queue="frontend_results", durable=True)

    def _get_queue_size(self):
        q = self.channel.queue_declare(queue=QUEUE_SUBMISSIONS, passive=True)
        return q.method.message_count

    def _drain_results(self):
        avg_time = 0.0
        error_rate = 0.0
        total = 0
        errors = 0
        total_time = 0.0

        while True:
            method, props, body = self.channel.basic_get(queue=QUEUE_RESULTS)
            if not method or method is None:
                break
            try:
                result = json.loads(body.decode("utf-8"))
                total += 1
                total_time += result.get("tempo", 0)
                if result.get("erro"):
                    errors += 1
                
                self.channel.basic_ack(method.delivery_tag)
                
                # 🔄 O SEGREDO: Após calcular a métrica, encaminha a nota para o Streamlit!
                self.channel.basic_publish(
                    exchange="",
                    routing_key="frontend_results",
                    body=body,
                    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json")
                )
            except Exception:
                self.channel.basic_nack(method.delivery_tag, requeue=False)

        if total > 0:
            avg_time = round(total_time / total, 2)
            error_rate = round(errors / total, 4)

        return avg_time, error_rate, total

    def _get_idle_workers(self):
        idle_seconds = self.kb.get_threshold("idle_seconds")
        return self.kb.get_idle_workers(idle_seconds)

    def collect_metrics(self):
        queue_size = self._get_queue_size()
        active_workers = self.kb.get_active_workers()
        avg_time, error_rate, results_drained = self._drain_results()
        idle_pids = self._get_idle_workers()

        metrics = {
            "queue_size": queue_size,
            "active_workers": active_workers,
            "avg_correction_time": avg_time,
            "error_rate": error_rate,
            "idle_workers": len(idle_pids),
            "results_since_last_cycle": results_drained,
            "timestamp": time.time(),
        }
        return metrics

    def publish_metrics(self, metrics):
        self.channel.basic_publish(
            exchange=EXCHANGE_METRICS,
            routing_key="",
            body=json.dumps(metrics, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(content_type="application/json"),
        )

    def run_loop(self, cycles=None):
        count = 0
        try:
            while True:
                metrics = self.collect_metrics()
                self.publish_metrics(metrics)
                print(f"[monitor] fila={metrics['queue_size']} "
                      f"workers={metrics['active_workers']} "
                      f"avg_time={metrics['avg_correction_time']}s "
                      f"error_rate={metrics['error_rate']} "
                      f"idle={metrics['idle_workers']} "
                      f"resultados={metrics['results_since_last_cycle']}")

                count += 1
                if cycles and count >= cycles:
                    break
                time.sleep(MONITOR_INTERVAL)
        except KeyboardInterrupt:
            pass
        finally:
            self.connection.close()

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--cycles", type=int, default=None, help="Número de ciclos")
    args = parser.parse_args()
    Monitor().run_loop(cycles=args.cycles)