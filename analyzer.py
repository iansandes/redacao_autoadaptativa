import json
import pika

from config import RABBITMQ_HOST, EXCHANGE_METRICS, EXCHANGE_DIAGNOSTICS
from kb import KnowledgeBase


class Analyzer:
    def __init__(self):
        self.kb = KnowledgeBase()
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        self.channel = self.connection.channel()

        self.channel.exchange_declare(exchange=EXCHANGE_METRICS, exchange_type="fanout", durable=True)
        self.channel.exchange_declare(exchange=EXCHANGE_DIAGNOSTICS, exchange_type="fanout", durable=True)

        result = self.channel.queue_declare(queue="", exclusive=True)
        self.queue_name = result.method.queue
        self.channel.queue_bind(exchange=EXCHANGE_METRICS, queue=self.queue_name)

    def detect_symptoms(self, metrics):
        queue_overload = self.kb.get_threshold("queue_overload")
        time_threshold = self.kb.get_threshold("avg_correction_time")
        error_threshold = self.kb.get_threshold("error_rate")
        min_workers = self.kb.get_threshold("min_workers")

        symptoms = []

        overload = False
        if metrics["queue_size"] > queue_overload:
            overload = True
            symptoms.append({
                "type": "overload",
                "reason": f"fila={metrics['queue_size']} > threshold={queue_overload}",
            })
        elif metrics["avg_correction_time"] > 0 and metrics["avg_correction_time"] > time_threshold:
            overload = True
            symptoms.append({
                "type": "overload",
                "reason": f"avg_time={metrics['avg_correction_time']}s > threshold={time_threshold}s",
            })

        degradation = False
        if metrics["error_rate"] > error_threshold:
            degradation = True
            symptoms.append({
                "type": "degradation",
                "reason": f"error_rate={metrics['error_rate']} > threshold={error_threshold}",
            })

        underutilization = False
        if (
            metrics["queue_size"] == 0
            and metrics["idle_workers"] > 0
            and metrics["active_workers"] > min_workers
        ):
            underutilization = True
            symptoms.append({
                "type": "underutilization",
                "reason": f"fila=0, idle={metrics['idle_workers']}, active={metrics['active_workers']} > min={min_workers}",
            })

        priority = ["overload", "degradation", "underutilization", "normal"]
        if symptoms:
            dominant = next(s for p in priority for s in [s for s in symptoms if s["type"] == p] if s)["type"]
        else:
            dominant = "normal"

        if not symptoms:
            symptoms.append({"type": "normal", "reason": "nenhum sintoma detectado"})

        return {
            "dominant": dominant,
            "symptoms": symptoms,
            "metrics": metrics,
            "timestamp": metrics["timestamp"],
        }

    def publish_diagnosis(self, diagnosis):
        self.channel.basic_publish(
            exchange=EXCHANGE_DIAGNOSTICS,
            routing_key="",
            body=json.dumps(diagnosis, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(content_type="application/json"),
        )

    def run(self):
        print(f"[analyzer] Aguardando métricas em '{EXCHANGE_METRICS}'...")

        def callback(ch, method, properties, body):
            try:
                metrics = json.loads(body.decode("utf-8"))
                diagnosis = self.detect_symptoms(metrics)
                self.publish_diagnosis(diagnosis)

                print(f"[analyzer] {diagnosis['dominant'].upper():20s} "
                      f"| fila={metrics['queue_size']:3d} "
                      f"workers={metrics['active_workers']} "
                      f"idle={metrics['idle_workers']} "
                      f"avg_t={metrics['avg_correction_time']:6.2f}s "
                      f"err={metrics['error_rate']:.3f}")

            except Exception as e:
                print(f"[analyzer] Erro: {e}")

            ch.basic_ack(delivery_tag=method.delivery_tag)

        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback)

        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self.connection.close()


if __name__ == "__main__":
    Analyzer().run()