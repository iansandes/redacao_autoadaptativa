import json
import pika

from config import RABBITMQ_HOST, EXCHANGE_METRICS, EXCHANGE_PREDICTIONS, EXCHANGE_DIAGNOSTICS
from kb import KnowledgeBase


class Analyzer:
    def __init__(self):
        self.kb = KnowledgeBase()
        self.last_prediction = None

        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        self.channel = self.connection.channel()

        self.channel.exchange_declare(exchange=EXCHANGE_METRICS, exchange_type="fanout", durable=True)
        self.channel.exchange_declare(exchange=EXCHANGE_PREDICTIONS, exchange_type="fanout", durable=True)
        self.channel.exchange_declare(exchange=EXCHANGE_DIAGNOSTICS, exchange_type="fanout", durable=True)

        q_metrics = self.channel.queue_declare(queue="", exclusive=True)
        self.q_metrics_name = q_metrics.method.queue
        self.channel.queue_bind(exchange=EXCHANGE_METRICS, queue=self.q_metrics_name)

        q_pred = self.channel.queue_declare(queue="", exclusive=True)
        self.q_pred_name = q_pred.method.queue
        self.channel.queue_bind(exchange=EXCHANGE_PREDICTIONS, queue=self.q_pred_name)

    def detect_symptoms(self, metrics, prediction=None):
        queue_overload = self.kb.get_threshold("queue_overload")
        time_threshold = self.kb.get_threshold("avg_correction_time")
        error_threshold = self.kb.get_threshold("error_rate")
        min_workers = self.kb.get_threshold("min_workers")

        symptoms = []
        forecast = None

        if prediction and prediction["prediction_t5"] is not None:
            pred_val = prediction["prediction_t5"]
            if pred_val > queue_overload:
                forecast = {
                    "type": "overload_forecast",
                    "severity": "critical",
                    "reason": (f"previsao t+5s={pred_val:.0f} > "
                               f"threshold={queue_overload}, "
                               f"tendencia={prediction['trend']}"),
                }
            elif prediction.get("prediction_t10") and prediction["prediction_t10"] > queue_overload:
                forecast = {
                    "type": "overload_forecast",
                    "severity": "warning",
                    "reason": (f"previsao t+10s={prediction['prediction_t10']:.0f} > "
                               f"threshold={queue_overload}"),
                }

        if metrics["queue_size"] > queue_overload:
            symptoms.append({
                "type": "overload",
                "reason": f"fila={metrics['queue_size']} > threshold={queue_overload}",
            })
        elif metrics["avg_correction_time"] > 0 and metrics["avg_correction_time"] > time_threshold:
            symptoms.append({
                "type": "overload",
                "reason": f"avg_time={metrics['avg_correction_time']}s > threshold={time_threshold}s",
            })

        if metrics["error_rate"] > error_threshold:
            symptoms.append({
                "type": "degradation",
                "reason": f"error_rate={metrics['error_rate']} > threshold={error_threshold}",
            })

        if (
            metrics["queue_size"] == 0
            and metrics["idle_workers"] > 0
            and metrics["active_workers"] > min_workers
        ):
            symptoms.append({
                "type": "underutilization",
                "reason": f"fila=0, idle={metrics['idle_workers']}, active={metrics['active_workers']} > min={min_workers}",
            })

        if forecast:
            symptoms.append(forecast)
            if not any(s["type"] in ("overload", "degradation", "underutilization") for s in symptoms):
                symptoms.append({"type": "normal", "reason": "nenhum sintoma atual, mas previsao indica overload"})

        priority = ["overload", "overload_forecast", "degradation", "underutilization", "normal"]
        if symptoms:
            dominant = next(
                s for p in priority
                for s in [s for s in symptoms if s["type"] == p]
                if s
            )["type"]
        else:
            dominant = "normal"
            symptoms.append({"type": "normal", "reason": "nenhum sintoma detectado"})

        return {
            "dominant": dominant,
            "symptoms": symptoms,
            "metrics": metrics,
            "prediction": prediction,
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
        print(f"[analyzer] Aguardando métricas em '{EXCHANGE_METRICS}' e previsoes em '{EXCHANGE_PREDICTIONS}'...")

        def on_metrics(ch, method, properties, body):
            try:
                metrics = json.loads(body.decode("utf-8"))
                pred = self.last_prediction

                if pred and abs(pred["timestamp"] - metrics["timestamp"]) > 10:
                    pred = None

                diagnosis = self.detect_symptoms(metrics, prediction=pred)
                self.publish_diagnosis(diagnosis)

                extra = ""
                if pred and diagnosis["dominant"] == "overload_forecast":
                    extra = f" | PREVISAO t+5s={pred['prediction_t5']:.0f} ({pred['trend']})"
                print(f"[analyzer] {diagnosis['dominant'].upper():20s} "
                      f"| fila={metrics['queue_size']:3d} "
                      f"workers={metrics['active_workers']} "
                      f"idle={metrics['idle_workers']} "
                      f"avg_t={metrics['avg_correction_time']:6.2f}s "
                      f"err={metrics['error_rate']:.3f}"
                      f"{extra}")
            except Exception as e:
                print(f"[analyzer] Erro: {e}")
            ch.basic_ack(delivery_tag=method.delivery_tag)

        def on_prediction(ch, method, properties, body):
            try:
                self.last_prediction = json.loads(body.decode("utf-8"))
            except Exception as e:
                print(f"[analyzer] Erro ao receber previsao: {e}")
            ch.basic_ack(delivery_tag=method.delivery_tag)

        self.channel.basic_consume(queue=self.q_metrics_name, on_message_callback=on_metrics)
        self.channel.basic_consume(queue=self.q_pred_name, on_message_callback=on_prediction)

        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self.connection.close()


if __name__ == "__main__":
    Analyzer().run()