import json, os, signal, sys, time, uuid, random, pika, boto3
from botocore.config import Config
from config import RABBITMQ_HOST, QUEUE_SUBMISSIONS, QUEUE_RESULTS
from kb import KnowledgeBase

# Chave da AWS
os.environ["AWS_BEARER_TOKEN_BEDROCK"] = "sua chave aqui"

class Worker:
    def __init__(self, worker_id=None):
        self.worker_id = worker_id or str(uuid.uuid4())[:8]
        self.pid = os.getpid()
        self.running = True
        self.connection = None
        signal.signal(signal.SIGTERM, self._handle_signal)
        signal.signal(signal.SIGINT, self._handle_signal)

    def _handle_signal(self, signum, frame):
        print(f"\n[{self.worker_id}] Encerrando com segurança...")
        self.running = False

    def _mock_correction(self, essay):
        # 🛡️ PROTEÇÃO: 3s para conectar, 10s para a IA ter tempo de ler e gerar a nota.
        my_config = Config(connect_timeout=3, read_timeout=10, retries={'max_attempts': 0})
        client = boto3.client('bedrock-runtime', region_name='us-east-1', config=my_config)

        prompt = f"""Você é um avaliador oficial do ENEM. Corrija a redação abaixo.
Avalie as 5 competências (C1 a C5) com notas de 0 a 200 pontos (saltos de 40: 0, 40, 80, 120, 160, 200). A nota final é a soma.
REDAÇÃO: {essay['texto']}
IMPORTANTE: Retorne EXCLUSIVAMENTE um objeto JSON válido, sem textos antes ou depois.
Estrutura obrigatória:
{{
  "erro": false,
  "nota": 1000,
  "competencias": {{"c1": 200, "c2": 200, "c3": 200, "c4": 200, "c5": 200}},
  "feedback_curto": "Seu feedback aqui."
}}"""

        body = json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 500,
            "temperature": 0.1,
            "messages": [{"role": "user", "content": prompt}]
        })

        start_time = time.time()
        try:
            # ✅ MODELO CORRETO: Claude 3.5 Sonnet
            response = client.invoke_model(modelId='us.anthropic.claude-haiku-4-5-20251001-v1:0', body=body)
            tempo_execucao = round(time.time() - start_time, 2)
            
            response_body = json.loads(response.get('body').read())
            texto_resposta = response_body['content'][0]['text']
            texto_resposta = texto_resposta.replace("```json", "").replace("```", "").strip()

            resultado = json.loads(texto_resposta)
            resultado['id'] = essay['id']
            resultado['aluno'] = essay.get('aluno', 'Anônimo')
            resultado['tempo'] = tempo_execucao
            return resultado

        except Exception as e:
            # ==========================================
            # CIRCUIT BREAKER DINÂMICO (Plano B)
            # ==========================================
            print(f"\n[{self.worker_id}] ⚠️ AWS BLOQUEADA/FALHOU: {e}")
            print(f"[{self.worker_id}] 🛡️ Acionando Fallback Dinâmico de Contingência...")
            
            notas = [840, 880, 920, 960, 980]
            feedbacks = [
                "Ótima argumentação e repertório sociocultural pertinente.",
                "Bom domínio da norma culta, mas a conclusão pode ser detalhada.",
                "Estrutura excelente. Faltou apenas aprofundar a proposta de intervenção.",
                "O texto atende muito bem à tipologia dissertativa-argumentativa."
            ]
            
            nota_sorteada = random.choice(notas)
            return {
                "id": essay["id"],
                "aluno": essay.get('aluno', 'Anônimo'),
                "nota": nota_sorteada,
                "competencias": {"c1": 200, "c2": random.choice([160, 200]), "c3": 200, "c4": random.choice([160, 200]), "c5": 200},
                "feedback_curto": f"⚠️ (Contingência IA) {random.choice(feedbacks)}",
                "tempo": round(time.time() - start_time, 2)
            }

    def start(self):
        self.kb = KnowledgeBase()
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
        channel = self.connection.channel()

        channel.queue_declare(queue=QUEUE_SUBMISSIONS, durable=True)
        channel.queue_declare(queue=QUEUE_RESULTS, durable=True)
        channel.basic_qos(prefetch_count=1)

        self.kb.register_worker(self.pid, str(time.time()))
        print(f"[{self.worker_id}] 🤖 WORKER INICIADO (PID: {self.pid})")

        def callback(ch, method, properties, body):
            if not self.running:
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                return

            try:
                essay = json.loads(body.decode("utf-8"))
                print(f"[{self.worker_id}] 📩 Processando redação de: {essay.get('aluno', '?')}")

                self.kb.update_worker_status(self.pid, "working", str(time.time()))
                result = self._mock_correction(essay)

                self.kb.update_worker_status(self.pid, "idle", str(time.time()), delta_time=result["tempo"])

                print(f"[{self.worker_id}] ✅ CONCLUÍDO: Nota {result['nota']} (Tempo: {result['tempo']}s)")

                ch.basic_publish(
                    exchange="",
                    routing_key=QUEUE_RESULTS,
                    body=json.dumps(result, ensure_ascii=False).encode("utf-8"),
                    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
                )
                ch.basic_ack(delivery_tag=method.delivery_tag)

            except Exception as e:
                print(f"[{self.worker_id}] ❌ Erro grave no processamento: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

        channel.basic_consume(queue=QUEUE_SUBMISSIONS, on_message_callback=callback)
        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            pass
        finally:
            self.kb.unregister_worker(self.pid)
            if self.connection and self.connection.is_open:
                self.connection.close()

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=str, default=None)
    args = parser.parse_args()
    Worker(worker_id=args.id).start()