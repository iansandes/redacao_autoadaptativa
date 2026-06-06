import json
import time
import pika

from config import RABBITMQ_HOST, EXCHANGE_DIAGNOSTICS, EXCHANGE_PLANS
from kb import KnowledgeBase


class Planner:
    def __init__(self):
        self.kb = KnowledgeBase()
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        self.channel = self.connection.channel()

        self.channel.exchange_declare(exchange=EXCHANGE_DIAGNOSTICS, exchange_type="fanout", durable=True)
        self.channel.exchange_declare(exchange=EXCHANGE_PLANS, exchange_type="fanout", durable=True)

        result = self.channel.queue_declare(queue="", exclusive=True)
        self.queue_name = result.method.queue
        self.channel.queue_bind(exchange=EXCHANGE_DIAGNOSTICS, queue=self.queue_name)
        
        # 🧠 CEREJA DO BOLO: Memória de curto prazo para Média Móvel (Sliding Window)
        self.time_history = []

    def _check_cooldown(self):
        cooldown = self.kb.get_threshold("scaling_cooldown")
        last_ts = self.kb.get_last_action_timestamp()
        if last_ts is None or last_ts == "0":
            return False, 0.0
        elapsed = time.time() - float(last_ts)
        return elapsed < cooldown, cooldown - elapsed

    def decide(self, diagnosis):
        dominant = diagnosis["dominant"]
        metrics = diagnosis["metrics"]

        in_cooldown, remaining = self._check_cooldown()
        if in_cooldown:
            return {
                "action": "STABILIZE",
                "justification": f"em cooldown por mais {remaining:.0f}s",
                "workers_delta": 0,
                "target_workers": metrics["active_workers"],
                "idle_pids": [],
                "timestamp": time.time(),
            }

        max_w = int(self.kb.get_threshold("max_workers"))
        min_w = int(self.kb.get_threshold("min_workers"))
        up_step = int(self.kb.get_threshold("scale_up_step"))
        down_step = int(self.kb.get_threshold("scale_down_step"))
        active = metrics["active_workers"]
        current_time = metrics["avg_correction_time"]

        # 🧠 Atualiza a janela deslizante de tempo
        if current_time > 0:
            self.time_history.append(current_time)
            if len(self.time_history) > 5:
                self.time_history.pop(0) # Mantém apenas as últimas 5 médias

        # 🚀 ANÁLISE PREDITIVA (A Mágica Analítica)
        if len(self.time_history) >= 3 and current_time > 0:
            media_historica = sum(self.time_history[:-1]) / len(self.time_history[:-1])
            # Se o tempo atual for 30% maior que a média histórica, o sistema está degradando!
            if current_time > media_historica * 1.30 and active < max_w:
                return {
                    "action": "SCALE_UP",
                    "justification": f"PREDITIVO: Tempo degradou de {media_historica:.2f}s para {current_time:.2f}s (+30%). Escalando preventivamente.",
                    "workers_delta": up_step,
                    "target_workers": min(active + up_step, max_w),
                    "idle_pids": [],
                    "timestamp": time.time(),
                }

        # 🧱 REGRAS REATIVAS PADRÃO (Safety Net)
        if dominant == "overload":
            if active < max_w:
                delta = up_step
                target = min(active + delta, max_w)
                return {
                    "action": "SCALE_UP",
                    "justification": f"REATIVO: Fila={metrics['queue_size']} extrapolou limite. active={active} < max={max_w}",
                    "workers_delta": target - active,
                    "target_workers": target,
                    "idle_pids": [],
                    "timestamp": time.time(),
                }
            else:
                return {
                    "action": "STABILIZE",
                    "justification": f"já no máximo de workers ({max_w})",
                    "workers_delta": 0,
                    "target_workers": active,
                    "idle_pids": [],
                    "timestamp": time.time(),
                }

        elif dominant == "underutilization":
            if active > min_w:
                idle_pids = self.kb.get_idle_workers(self.kb.get_threshold("idle_seconds"))
                remove = min(down_step, len(idle_pids), active - min_w)
                target = active - remove
                return {
                    "action": "SCALE_DOWN",
                    "justification": f"OTIMIZAÇÃO: Fila=0, ociosos={metrics['idle_workers']}, active={active} > min={min_w}",
                    "workers_delta": -remove,
                    "target_workers": target,
                    "idle_pids": idle_pids[:remove],
                    "timestamp": time.time(),
                }
            else:
                return {
                    "action": "STABILIZE",
                    "justification": f"já no mínimo de workers ({min_w})",
                    "workers_delta": 0,
                    "target_workers": active,
                    "idle_pids": [],
                    "timestamp": time.time(),
                }

        elif dominant == "degradation":
            if active < max_w:
                return {
                    "action": "SCALE_UP",
                    "justification": f"QUALIDADE: Taxa de erro={metrics['error_rate']} alarmante. active={active} < max={max_w}",
                    "workers_delta": 1,
                    "target_workers": active + 1,
                    "idle_pids": [],
                    "timestamp": time.time(),
                }
            else:
                return {
                    "action": "STABILIZE",
                    "justification": "degradação máxima detectada, mas já no teto de workers",
                    "workers_delta": 0,
                    "target_workers": active,
                    "idle_pids": [],
                    "timestamp": time.time(),
                }

        else:
            return {
                "action": "STABILIZE",
                "justification": "operação perfeitamente normal e saudável",
                "workers_delta": 0,
                "target_workers": active,
                "idle_pids": [],
                "timestamp": time.time(),
            }

    def publish_plan(self, plan):
        self.channel.basic_publish(
            exchange=EXCHANGE_PLANS,
            routing_key="",
            body=json.dumps(plan, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(content_type="application/json"),
        )

    def run(self):
        print(f"[planner] Aguardando diagnósticos em '{EXCHANGE_DIAGNOSTICS}'...")

        def callback(ch, method, properties, body):
            try:
                diagnosis = json.loads(body.decode("utf-8"))
                plan = self.decide(diagnosis)
                self.publish_plan(plan)
                print(f"[planner] {plan['action']:20s} "
                      f"| delta={plan['workers_delta']:+3d} "
                      f"→ target={plan['target_workers']} "
                      f"| {plan['justification']}")
            except Exception as e:
                print(f"[planner] Erro: {e}")
            ch.basic_ack(delivery_tag=method.delivery_tag)

        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback)

        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self.connection.close()


if __name__ == "__main__":
    Planner().run()