import sys
import os
import time

sys.path.insert(0, os.path.dirname(__file__))

from kb import KnowledgeBase
from monitor import Monitor
from analyzer import Analyzer
from planner import Planner
from executor import Executor


def init_system():
    kb = KnowledgeBase()
    kb.init_thresholds()

    state_defaults = {
        "active_workers": "0",
        "last_action": "NONE",
        "last_action_timestamp": "0",
    }
    for chave, valor in state_defaults.items():
        if kb.get_state(chave) is None:
            kb.set_state(chave, valor)

    print("[main] Knowledge Base pronta.")
    print(f"[main] Thresholds: queue_overload={kb.get_threshold('queue_overload')}, "
          f"max_workers={kb.get_threshold('max_workers')}, "
          f"scale_up_step={kb.get_threshold('scale_up_step')}")
    return kb


def spawn_initial_workers(initial_count=2):
    import subprocess

    worker_script = os.path.join(os.path.dirname(__file__), "worker.py")
    pids = []
    for i in range(initial_count):
        wid = f"w_init_{i}"
        proc = subprocess.Popen(
            [sys.executable, "-u", worker_script, "--id", wid],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        pids.append(proc.pid)
        print(f"[main] Worker inicial {wid} (PID={proc.pid})")

    time.sleep(2)

    kb = KnowledgeBase()
    active = kb.get_active_workers()
    kb.set_state("active_workers", str(active))
    print(f"[main] Estado sincronizado: {active} workers ativos")
    return pids


def run_demo_peak():
    import subprocess

    producer_script = os.path.join(os.path.dirname(__file__), "producer.py")
    subprocess.Popen(
        [sys.executable, producer_script, "--peak"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    print("[main] Simulador PICO iniciado (100 redações a 0.5s)")


def run_demo_idle():
    import subprocess

    producer_script = os.path.join(os.path.dirname(__file__), "producer.py")
    subprocess.Popen(
        [sys.executable, producer_script, "--count", "10", "--delay", "0.3"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    print("[main] Simulador IDLE iniciado (10 redações, depois silêncio)")


class SystemOrchestrator:
    def __init__(self):
        init_system()

        self.monitor = Monitor()
        self.analyzer = Analyzer()
        self.planner = Planner()
        self.executor = Executor()
        self.predictor = None
        try:
            if os.getenv("PREDICTOR_ENABLED", "true").lower() == "true":
                sys.path.insert(0, os.path.join(os.path.dirname(__file__), "predictor"))
                from predictor import Predictor
                self.predictor = Predictor()
                print("[main] Predictor carregado")
        except Exception as e:
            print(f"[main] Predictor nao disponivel: {e}")

    def run(self):
        import threading

        threads = [
            threading.Thread(target=self.monitor.run_loop, daemon=True),
            threading.Thread(target=self.analyzer.run, daemon=True),
            threading.Thread(target=self.planner.run, daemon=True),
            threading.Thread(target=self.executor.run, daemon=True),
        ]

        if self.predictor:
            threads.append(threading.Thread(target=self.predictor.run, daemon=True))

        for t in threads:
            t.start()
            time.sleep(0.3)

        print("[main] Sistema MAPE-K rodando. Pressione Ctrl+C para encerrar.")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n[main] Encerrando sistema...")
        finally:
            print("[main] Sistema finalizado.")

    def get_status(self):
        from kb import KnowledgeBase
        kb = KnowledgeBase()
        return {
            "active_workers": kb.get_active_workers(),
            "last_action": kb.get_state("last_action"),
            "decisions": kb.get_recent_decisions(10),
            "all_workers": kb.get_all_workers(),
        }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Sistema Autoadaptativo MAPE-K")
    parser.add_argument("--demo", choices=["peak", "idle"], help="Iniciar simulação automaticamente")
    parser.add_argument("--workers", type=int, default=2, help="Workers iniciais (padrão: 2)")
    args = parser.parse_args()

    if args.demo == "peak":
        pids = spawn_initial_workers(args.workers)
        orch = SystemOrchestrator()
        run_demo_peak()
        orch.run()
    elif args.demo == "idle":
        pids = spawn_initial_workers(args.workers)
        orch = SystemOrchestrator()
        run_demo_idle()
        orch.run()
    else:
        pids = spawn_initial_workers(args.workers)
        orch = SystemOrchestrator()
        orch.run()