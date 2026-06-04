import os
import time
import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from config import THRESHOLDS

load_dotenv()
# Postgres connection parameters (configurable via environment)
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", 5432))
POSTGRES_DB = os.getenv("POSTGRES_DB", "mapek")
POSTGRES_USER = os.getenv("POSTGRES_USER", "mapek")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "mapek")

CREATE_TABLES = """
CREATE TABLE IF NOT EXISTS thresholds (
    chave TEXT PRIMARY KEY,
    valor TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS system_state (
    chave TEXT PRIMARY KEY,
    valor TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS decisions (
    id SERIAL PRIMARY KEY,
    action TEXT NOT NULL,
    justification TEXT NOT NULL,
    workers_before INTEGER NOT NULL,
    workers_after INTEGER NOT NULL,
    timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workers (
    pid INTEGER PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'idle',
    last_active TEXT NOT NULL,
    corrections_done INTEGER DEFAULT 0,
    corrections_error INTEGER DEFAULT 0,
    total_correction_time DOUBLE PRECISION DEFAULT 0.0
);
"""


class KnowledgeBase:
    def __init__(self):
        self._init_db()

    def _get_conn(self):
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            cursor_factory=psycopg2.extras.RealDictCursor,
        )
        return conn

    def _init_db(self):
        conn = self._get_conn()
        cur = conn.cursor()
        # Split statements by ';' and execute non-empty parts
        for stmt in CREATE_TABLES.split(";"):
            stmt = stmt.strip()
            if not stmt:
                continue
            cur.execute(stmt)
        conn.commit()
        cur.close()
        conn.close()

    def init_thresholds(self, thresholds=None):
        if thresholds is None:
            thresholds = THRESHOLDS
        conn = self._get_conn()
        cur = conn.cursor()
        for chave, valor in thresholds.items():
            cur.execute(
                "INSERT INTO thresholds (chave, valor) VALUES (%s, %s) ON CONFLICT (chave) DO NOTHING",
                (chave, str(valor)),
            )
        conn.commit()
        cur.close()
        conn.close()

    def get_threshold(self, chave):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT valor FROM thresholds WHERE chave = %s", (chave,))
        row = cur.fetchone()
        cur.close()
        conn.close()
        return float(row["valor"]) if row else None

    def set_threshold(self, chave, valor):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO thresholds (chave, valor) VALUES (%s, %s) ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor",
            (chave, str(valor)),
        )
        conn.commit()
        cur.close()
        conn.close()

    def get_state(self, chave):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT valor FROM system_state WHERE chave = %s", (chave,))
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row["valor"] if row else None

    def set_state(self, chave, valor):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO system_state (chave, valor) VALUES (%s, %s) ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor",
            (chave, str(valor)),
        )
        conn.commit()
        cur.close()
        conn.close()

    def register_worker(self, pid, timestamp):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO workers (pid, status, last_active) VALUES (%s, 'idle', %s) ON CONFLICT (pid) DO UPDATE SET status = EXCLUDED.status, last_active = EXCLUDED.last_active",
            (pid, str(timestamp)),
        )
        conn.commit()
        cur.close()
        conn.close()

    def unregister_worker(self, pid):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("DELETE FROM workers WHERE pid = %s", (pid,))
        conn.commit()
        cur.close()
        conn.close()

    def update_worker_status(self, pid, status, timestamp=None, delta_time=None, error=False):
        conn = self._get_conn()
        cur = conn.cursor()
        set_clauses = ["status = %s"]
        params = [status]
        if timestamp:
            set_clauses.append("last_active = %s")
            params.append(str(timestamp))
        if delta_time is not None:
            set_clauses.append("corrections_done = corrections_done + 1")
            set_clauses.append("total_correction_time = total_correction_time + %s")
            params.append(delta_time)
        if error:
            set_clauses.append("corrections_error = corrections_error + 1")
        params.append(pid)
        sql = f"UPDATE workers SET {', '.join(set_clauses)} WHERE pid = %s"
        cur.execute(sql, tuple(params))
        conn.commit()
        cur.close()
        conn.close()

    def get_active_workers(self):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) as total FROM workers WHERE status IN ('idle', 'working')")
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row["total"]

    def get_idle_workers(self, idle_threshold_seconds):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT pid, last_active FROM workers WHERE status = 'idle'")
        rows = cur.fetchall()
        cur.close()
        conn.close()
        now = time.time()
        idle_pids = []
        for row in rows:
            try:
                last = float(row["last_active"])
            except Exception:
                continue
            if now - last > idle_threshold_seconds:
                idle_pids.append(row["pid"])
        return idle_pids

    def get_all_workers(self):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT pid, status, last_active FROM workers")
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return [dict(r) for r in rows]

    def get_oldest_idle_pid(self):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT pid FROM workers WHERE status = 'idle' ORDER BY last_active ASC LIMIT 1")
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row["pid"] if row else None

    def get_total_stats(self):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT COALESCE(SUM(corrections_done), 0) as done, "
            "COALESCE(SUM(corrections_error), 0) as err, "
            "COALESCE(SUM(total_correction_time), 0.0) as total_time "
            "FROM workers"
        )
        row = cur.fetchone()
        cur.close()
        conn.close()
        return dict(row)

    def record_decision(self, action, justification, workers_before, workers_after, timestamp):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO decisions (action, justification, workers_before, workers_after, timestamp) "
            "VALUES (%s, %s, %s, %s, %s)",
            (action, justification, workers_before, workers_after, timestamp),
        )
        conn.commit()
        cur.close()
        conn.close()

    def get_last_action_timestamp(self):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT timestamp FROM decisions ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row["timestamp"] if row else None

    def get_recent_decisions(self, limit=5):
        conn = self._get_conn()
        cur = conn.cursor()
        cur.execute("SELECT * FROM decisions ORDER BY id DESC LIMIT %s", (limit,))
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return [dict(r) for r in rows]


if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "init":
        kb = KnowledgeBase()
        kb.init_thresholds()
        print("Knowledge Base inicializada com thresholds padrão.")

        state_defaults = {
            "active_workers": "0",
            "last_action": "NONE",
            "last_action_timestamp": "0",
        }
        for chave, valor in state_defaults.items():
            kb.set_state(chave, valor)

        print(f"Postgres DB configured at: {POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}")
        print("Tabelas: thresholds, system_state, decisions, workers")