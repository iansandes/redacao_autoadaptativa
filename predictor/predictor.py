import json
import time
import pika
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from config import RABBITMQ_HOST, EXCHANGE_METRICS, EXCHANGE_PREDICTIONS

HISTORICO_MAX = 30


class Predictor:
    def __init__(self):
        self.historico = []

        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        self.channel = self.connection.channel()

        self.channel.exchange_declare(exchange=EXCHANGE_METRICS, exchange_type="fanout", durable=True)
        self.channel.exchange_declare(exchange=EXCHANGE_PREDICTIONS, exchange_type="fanout", durable=True)

        result = self.channel.queue_declare(queue="", exclusive=True)
        self.queue_name = result.method.queue
        self.channel.queue_bind(exchange=EXCHANGE_METRICS, queue=self.queue_name)

    def _regressao_linear(self, amostras, passos_frente=1):
        n = len(amostras)
        if n < 3:
            return None, None, None

        x = list(range(n))
        y = [a["queue_size"] for a in amostras]

        N = n
        sum_x = sum(x)
        sum_y = sum(y)
        sum_xy = sum(xi * yi for xi, yi in zip(x, y))
        sum_xx = sum(xi * xi for xi in x)

        denom = N * sum_xx - sum_x * sum_x
        if denom == 0:
            return None, None, None

        declive = (N * sum_xy - sum_x * sum_y) / denom
        intercepto = (sum_y - declive * sum_x) / N

        valor_atual = intercepto + declive * (n - 1)
        previsao = intercepto + declive * (n - 1 + passos_frente)

        residuos = [yi - (intercepto + declive * xi) for xi, yi in zip(x, y)]
        variancia_residual = sum(r * r for r in residuos) / (N - 2) if N > 2 else 0
        variancia_x = sum((xi - sum_x / N) ** 2 for xi in x) / N
        erro_padrao = (variancia_residual / (N * variancia_x)) ** 0.5 if variancia_x > 0 and variancia_residual > 0 else 0

        return previsao, declive, erro_padrao

    def _classificar_tendencia(self, declive, erro_padrao):
        if declive is None:
            return "unknown", 0.0

        if abs(declive) < 0.3:
            return "stable", 0.0

        intensidade = abs(declive)

        if declive > 0:
            if intensidade > 2.0:
                return "rising_fast", intensidade
            return "rising", intensidade
        else:
            if intensidade > 2.0:
                return "falling_fast", intensidade
            return "falling", intensidade

    def _calcular_intervalo(self, previsao, erro_padrao, passos_frente):
        if previsao is None or erro_padrao is None or erro_padrao == 0:
            return None, None
        margem = 1.96 * erro_padrao * (passos_frente + 1)
        return previsao - margem, previsao + margem

    def _get_confidence(self, n, erro_padrao, declive):
        if n < 5:
            return "low"
        if erro_padrao is None or erro_padrao > 3.0 or abs(declive or 0) < 0.1:
            return "low"
        if n < 10 or erro_padrao > 1.5:
            return "medium"
        return "high"

    def predict(self, metrics):
        self.historico.append({
            "queue_size": metrics["queue_size"],
            "active_workers": metrics["active_workers"],
            "timestamp": metrics["timestamp"],
        })

        if len(self.historico) > HISTORICO_MAX:
            self.historico.pop(0)

        n = len(self.historico)

        pred_t5, declive, erro_padrao = self._regressao_linear(self.historico, passos_frente=1)
        pred_t10, _, _ = self._regressao_linear(self.historico, passos_frente=2)

        tendencia, intensidade = self._classificar_tendencia(declive, erro_padrao)
        confianca = self._get_confidence(n, erro_padrao, declive)
        intervalo_inf, intervalo_sup = self._calcular_intervalo(pred_t5, erro_padrao, 1)

        return {
            "queue_size_atual": metrics["queue_size"],
            "active_workers": metrics["active_workers"],
            "prediction_t5": round(pred_t5, 1) if pred_t5 is not None else None,
            "prediction_t10": round(pred_t10, 1) if pred_t10 is not None else None,
            "trend": tendencia,
            "trend_intensity": round(intensidade, 2),
            "confidence": confianca,
            "samples": n,
            "interval_inferior": round(intervalo_inf, 1) if intervalo_inf is not None else None,
            "interval_superior": round(intervalo_sup, 1) if intervalo_sup is not None else None,
            "timestamp": time.time(),
        }

    def publish_prediction(self, prediction):
        self.channel.basic_publish(
            exchange=EXCHANGE_PREDICTIONS,
            routing_key="",
            body=json.dumps(prediction, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(content_type="application/json"),
        )

    def run(self):
        print(f"[predictor] Aguardando métricas em '{EXCHANGE_METRICS}'...")

        def callback(ch, method, properties, body):
            try:
                metrics = json.loads(body.decode("utf-8"))
                prediction = self.predict(metrics)
                self.publish_prediction(prediction)

                pred_str = f"t+5s={prediction['prediction_t5']}" if prediction['prediction_t5'] is not None else "insuficiente"
                print(f"[predictor] fila={metrics['queue_size']:3d} "
                      f"{pred_str:15s} "
                      f"tend={prediction['trend']:12s} "
                      f"conf={prediction['confidence']:6s} "
                      f"n={prediction['samples']:2d}")

            except Exception as e:
                print(f"[predictor] Erro: {e}")

            ch.basic_ack(delivery_tag=method.delivery_tag)

        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback)

        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self.connection.close()


if __name__ == "__main__":
    Predictor().run()