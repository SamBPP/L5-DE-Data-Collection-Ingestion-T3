from typing import Dict, Any, Iterable, Optional
import json, csv, os, sqlite3
from pathlib import Path

class BaseSink:
    def write(self, event: Dict[str, Any]) -> None:
        raise NotImplementedError

class ConsoleSink(BaseSink):
    def write(self, event: Dict[str, Any]) -> None:
        print(json.dumps(event, ensure_ascii=False))

class JsonlSink(BaseSink):
    def __init__(self, path: str) -> None:
        self.path = path
        Path(os.path.dirname(path) or ".").mkdir(parents=True, exist_ok=True)
    def write(self, event: Dict[str, Any]) -> None:
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")

class CsvSink(BaseSink):
    def __init__(self, path: str) -> None:
        self.path = path
        Path(os.path.dirname(path) or ".").mkdir(parents=True, exist_ok=True)
        self._fieldnames: Optional[list[str]] = None
    def write(self, event: Dict[str, Any]) -> None:
        # Initialize header lazily
        if self._fieldnames is None:
            self._fieldnames = sorted(event.keys())
            new_file = not os.path.exists(self.path)
            with open(self.path, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=self._fieldnames)
                if new_file: w.writeheader()
                w.writerow({k: event.get(k) for k in self._fieldnames})
        else:
            with open(self.path, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=self._fieldnames)
                w.writerow({k: event.get(k) for k in self._fieldnames})

class SqliteSink(BaseSink):
    def __init__(self, db_path: str, table: str = "events") -> None:
        self.db_path = db_path
        self.table = table
        self._ensure_table()
    def _ensure_table(self) -> None:
        con = sqlite3.connect(self.db_path)
        cur = con.cursor()
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.table} (
                event_id TEXT PRIMARY KEY,
                event_type TEXT,
                ts TEXT,
                payload TEXT
            )
        """)
        con.commit()
        con.close()
    def write(self, event: Dict[str, Any]) -> None:
        con = sqlite3.connect(self.db_path)
        cur = con.cursor()
        cur.execute(f"""
            INSERT OR IGNORE INTO {self.table}(event_id, event_type, ts, payload)
            VALUES (?, ?, ?, ?)
        """, (event.get("event_id"), event.get("event_type"), event.get("ts"), json.dumps(event)))
        con.commit()
        con.close()
