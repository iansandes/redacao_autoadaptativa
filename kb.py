import sqlite3
import os
from config import THRESHOLDS

DB_PATH = os.path.join(os.path.dirname(__file__), "mapek.db")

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
    id INTEGER PRIMARY KEY AUTOINCREMENT,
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
    total_correction_time REAL DEFAULT 0.0
);
"""


class KnowledgeBase:
    def __init__(self, db_path=DB_PATH):
        self.db_path = db_path
        self._init_db()

    def _get_conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        conn = self._get_conn()
        conn.executescript(CREATE_TABLES)
        conn.commit()
        conn.close()

    def init_thresholds(self, thresholds=None):
        if thresholds is None:
            thresholds = THRESHOLDS
        conn = self._get_conn()
        for chave, valor in thresholds.items():
            conn.execute(
                "INSERT OR IGNORE INTO thresholds (chave, valor) VALUES (?, ?)",
                (chave, valor),
            )
        conn.commit()
        conn.close()

    def get_threshold(self, chave):
        conn = self._get_conn()
        row = conn.execute(
            "SELECT valor FROM thresholds WHERE chave = ?", (chave,)
        ).fetchone()
        conn.close()
        return float(row["valor"]) if row else None

    def set_threshold(self, chave, valor):
        conn = self._get_conn()
        conn.execute(
            "INSERT OR REPLACE INTO thresholds (chave, valor) VALUES (?, ?)",
            (chave, str(valor)),
        )
        conn.commit()
        conn.close()

    def get_state(self, chave):
        conn = self._get_conn()
        row = conn.execute(
            "SELECT valor FROM system_state WHERE chave = ?", (chave,)
        ).fetchone()
        conn.close()
        return row["valor"] if row else None

    def set_state(self, chave, valor):
        conn = self._get_conn()
        conn.execute(
            "INSERT OR REPLACE INTO system_state (chave, valor) VALUES (?, ?)",
            (chave, str(valor)),
        )
        conn.commit()
        conn.close()

    def register_worker(self, pid, timestamp):
        conn = self._get_conn()
        conn.execute(
            "INSERT OR REPLACE INTO workers (pid, status, last_active) VALUES (?, 'idle', ?)",
            (pid, timestamp),
        )
        conn.commit()
        conn.close()

    def unregister_worker(self, pid):
        conn = self._get_conn()
        conn.execute("DELETE FROM workers WHERE pid = ?", (pid,))
        conn.commit()
        conn.close()

    def update_worker_status(self, pid, status, timestamp=None, delta_time=None, error=False):
        conn = self._get_conn()
        sets = ["status = ?"]
        params = [status]
        if timestamp:
            sets.append("last_active = ?")
            params.append(timestamp)
        if delta_time is not None:
            sets.append("corrections_done = corrections_done + 1")
            sets.append("total_correction_time = total_correction_time + ?")
            params.append(delta_time)
        if error:
            sets.append("corrections_error = corrections_error + 1")
        params.append(pid)
        conn.execute(
            f"UPDATE workers SET {', '.join(sets)} WHERE pid = ?",
            params,
        )
        conn.commit()
        conn.close()

    def get_active_workers(self):
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT COUNT(*) as total FROM workers WHERE status IN ('idle', 'working')"
        ).fetchone()
        conn.close()
        return rows["total"]

    def get_idle_workers(self, idle_threshold_seconds):
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT pid, last_active FROM workers WHERE status = 'idle'"
        ).fetchall()
        conn.close()
        import time
        now = time.time()
        idle_pids = []
        for row in rows:
            last = float(row["last_active"])
            if now - last > idle_threshold_seconds:
                idle_pids.append(row["pid"])
        return idle_pids

    def get_all_workers(self):
        conn = self._get_conn()
        rows = conn.execute("SELECT pid, status, last_active FROM workers").fetchall()
        conn.close()
        return [dict(r) for r in rows]

    def get_oldest_idle_pid(self):
        conn = self._get_conn()
        row = conn.execute(
            "SELECT pid FROM workers WHERE status = 'idle' ORDER BY last_active ASC LIMIT 1"
        ).fetchone()
        conn.close()
        return row["pid"] if row else None

    def get_total_stats(self):
        conn = self._get_conn()
        row = conn.execute(
            "SELECT COALESCE(SUM(corrections_done), 0) as done, "
            "COALESCE(SUM(corrections_error), 0) as err, "
            "COALESCE(SUM(total_correction_time), 0.0) as total_time "
            "FROM workers"
        ).fetchone()
        conn.close()
        return dict(row)

    def record_decision(self, action, justification, workers_before, workers_after, timestamp):
        conn = self._get_conn()
        conn.execute(
            "INSERT INTO decisions (action, justification, workers_before, workers_after, timestamp) "
            "VALUES (?, ?, ?, ?, ?)",
            (action, justification, workers_before, workers_after, timestamp),
        )
        conn.commit()
        conn.close()

    def get_last_action_timestamp(self):
        conn = self._get_conn()
        row = conn.execute(
            "SELECT timestamp FROM decisions ORDER BY id DESC LIMIT 1"
        ).fetchone()
        conn.close()
        return row["timestamp"] if row else None

    def get_recent_decisions(self, limit=5):
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT * FROM decisions ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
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

        print(f"Banco criado em: {DB_PATH}")
        print("Tabelas: thresholds, system_state, decisions, workers")