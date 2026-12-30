"""SQLite persistence for inbox, projections, retries, DLQ and checkpoints."""
import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

class SQLiteStore:
    def __init__(self, database: str | Path = ":memory:"):
        self.db = sqlite3.connect(str(database), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        self._schema()

    def _schema(self):
        with self.lock, self.db:
            self.db.executescript("""
            CREATE TABLE IF NOT EXISTS inbox(
                message_id TEXT PRIMARY KEY,
                event_key TEXT NOT NULL,
                event_type TEXT NOT NULL,
                processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS projections(
                event_key TEXT PRIMARY KEY,
                state_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dead_letters(
                message_id TEXT PRIMARY KEY,
                event_key TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                error TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS checkpoints(
                name TEXT PRIMARY KEY,
                cursor TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            """)

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def process_once(self, message) -> bool:
        """Return True when applied; False when already in the inbox."""
        with self.lock:
            try:
                self.db.execute("BEGIN IMMEDIATE")
                seen = self.db.execute(
                    "SELECT 1 FROM inbox WHERE message_id=?", (message.message_id,)
                ).fetchone()
                if seen:
                    self.db.commit()
                    return False
                row = self.db.execute(
                    "SELECT state_json FROM projections WHERE event_key=?",
                    (message.event_key,)
                ).fetchone()
                state = json.loads(row["state_json"]) if row else {
                    "event_key": message.event_key, "message_count": 0
                }
                state["message_count"] += 1
                state["last_message_id"] = message.message_id
                state["last_event_type"] = message.event_type
                state["latest_payload"] = message.payload
                self.db.execute(
                    """INSERT INTO projections(event_key,state_json) VALUES(?,?)
                    ON CONFLICT(event_key) DO UPDATE SET state_json=excluded.state_json""",
                    (message.event_key, json.dumps(state, sort_keys=True))
                )
                self.db.execute(
                    "INSERT INTO inbox(message_id,event_key,event_type) VALUES(?,?,?)",
                    (message.message_id, message.event_key, message.event_type)
                )
                self.db.commit()
                return True
            except Exception:
                self.db.rollback()
                raise

    def get_projection(self, event_key: str) -> dict[str, Any]:
        with self.lock:
            row = self.db.execute(
                "SELECT state_json FROM projections WHERE event_key=?", (event_key,)
            ).fetchone()
            return json.loads(row["state_json"]) if row else {}

    def is_processed(self, message_id: str) -> bool:
        with self.lock:
            return self.db.execute(
                "SELECT 1 FROM inbox WHERE message_id=?", (message_id,)
            ).fetchone() is not None

    def save_dead_letter(self, message, error: str, attempts: int):
        with self.lock, self.db:
            self.db.execute(
                """INSERT OR REPLACE INTO dead_letters
                (message_id,event_key,payload_json,error,attempts) VALUES(?,?,?,?,?)""",
                (message.message_id, message.event_key,
                 json.dumps(message.payload, sort_keys=True), error, attempts)
            )

    def dead_letter_count(self) -> int:
        with self.lock:
            return int(self.db.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0])

    def save_checkpoint(self, name: str, cursor: int | str):
        with self.lock, self.db:
            self.db.execute(
                """INSERT INTO checkpoints(name,cursor) VALUES(?,?)
                ON CONFLICT(name) DO UPDATE SET cursor=excluded.cursor,
                updated_at=CURRENT_TIMESTAMP""", (name, str(cursor))
            )

    def get_checkpoint(self, name: str, default: str = "0") -> str:
        with self.lock:
            row = self.db.execute(
                "SELECT cursor FROM checkpoints WHERE name=?", (name,)
            ).fetchone()
            return row["cursor"] if row else default
