"""SQLite persistence for report windows, continuation segments, unique readings, and publications.

The store is deliberately append-mostly and keeps one serialized connection per
service instance so out-of-order segment arrivals, retries, and reconnect
backfills survive process restarts when a file database is used.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Any, Iterable, Mapping, Sequence

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS report_windows (
    window_id TEXT PRIMARY KEY,
    crusher_id TEXT NOT NULL DEFAULT '',
    window_start_ms INTEGER NOT NULL,
    window_end_ms INTEGER NOT NULL,
    late_grace_ms INTEGER NOT NULL DEFAULT 5000,
    micro_batch_size INTEGER NOT NULL DEFAULT 32,
    pad_to_multiple INTEGER NOT NULL DEFAULT 0,
    expected_segment_count INTEGER NOT NULL DEFAULT 0,
    expected_sample_count INTEGER NOT NULL DEFAULT 0,
    policy_version TEXT NOT NULL,
    scale_version INTEGER NOT NULL,
    base_revision INTEGER NOT NULL,
    pin_state_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'OPEN',
    window_digest TEXT NOT NULL DEFAULT '',
    accepted_count INTEGER NOT NULL DEFAULT 0,
    padded_slots INTEGER NOT NULL DEFAULT 0,
    rejected_future INTEGER NOT NULL DEFAULT 0,
    rejected_expired INTEGER NOT NULL DEFAULT 0,
    rejected_duplicate INTEGER NOT NULL DEFAULT 0,
    segment_count INTEGER NOT NULL DEFAULT 0,
    settlement_json TEXT NOT NULL DEFAULT '{}',
    frozen_reason TEXT NOT NULL DEFAULT '',
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    settled_at_ms INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS window_segments (
    window_id TEXT NOT NULL,
    segment_id TEXT NOT NULL,
    segment_seq INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT NOT NULL UNIQUE,
    payload_digest TEXT NOT NULL,
    raw_count INTEGER NOT NULL DEFAULT 0,
    accepted_count INTEGER NOT NULL DEFAULT 0,
    padded_slots INTEGER NOT NULL DEFAULT 0,
    rejected_future INTEGER NOT NULL DEFAULT 0,
    rejected_expired INTEGER NOT NULL DEFAULT 0,
    rejected_duplicate INTEGER NOT NULL DEFAULT 0,
    received_at_ms INTEGER NOT NULL,
    PRIMARY KEY (window_id, segment_id)
);
CREATE TABLE IF NOT EXISTS window_readings (
    window_id TEXT NOT NULL,
    shard_id TEXT NOT NULL,
    sample_key TEXT NOT NULL,
    segment_id TEXT NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (window_id, shard_id, sample_key)
);
CREATE TABLE IF NOT EXISTS window_publications (
    publication_id INTEGER PRIMARY KEY AUTOINCREMENT,
    window_id TEXT NOT NULL,
    phase TEXT NOT NULL,
    action TEXT NOT NULL,
    alarm INTEGER NOT NULL,
    provisional INTEGER NOT NULL DEFAULT 0,
    risk REAL NOT NULL DEFAULT 0.0,
    model_score REAL NOT NULL DEFAULT 0.0,
    threshold REAL NOT NULL DEFAULT 0.0,
    coverage REAL NOT NULL DEFAULT 0.0,
    active_count INTEGER NOT NULL DEFAULT 0,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS window_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    window_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_window_readings_window ON window_readings(window_id);
CREATE INDEX IF NOT EXISTS idx_window_publications_window ON window_publications(window_id, publication_id);
"""

WINDOW_COLUMNS = (
    "window_id, crusher_id, window_start_ms, window_end_ms, late_grace_ms, micro_batch_size, "
    "pad_to_multiple, expected_segment_count, expected_sample_count, policy_version, scale_version, "
    "base_revision, pin_state_json, status, window_digest, accepted_count, padded_slots, "
    "rejected_future, rejected_expired, rejected_duplicate, segment_count, settlement_json, "
    "frozen_reason, created_at_ms, updated_at_ms, settled_at_ms"
)


def now_ms() -> int:
    return int(time.time() * 1000)


class WindowLedgerStore:
    """Thread-safe SQLite store for the window continuation protocol."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = str(db_path)
        self._is_memory = self._db_path == ":memory:"
        self._lock = threading.RLock()
        if not self._is_memory:
            from pathlib import Path

            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path, timeout=5.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=5000;")
        if not self._is_memory:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------ windows
    def insert_window(self, row: Mapping[str, Any], ts_ms: int | None = None) -> None:
        ts = ts_ms or now_ms()
        with self._lock:
            self._conn.execute(
                "INSERT INTO report_windows (" + WINDOW_COLUMNS + ") VALUES (" + ",".join("?" for _ in WINDOW_COLUMNS.split(",")) + ")",
                (
                    row["window_id"], row.get("crusher_id", ""), int(row["window_start_ms"]), int(row["window_end_ms"]),
                    int(row.get("late_grace_ms", 5000)), int(row.get("micro_batch_size", 32)),
                    1 if row.get("pad_to_multiple") else 0, int(row.get("expected_segment_count", 0)),
                    int(row.get("expected_sample_count", 0)), row["policy_version"], int(row["scale_version"]),
                    int(row["base_revision"]), json.dumps(row.get("pin_state", {}), sort_keys=True),
                    row.get("status", "OPEN"), row.get("window_digest", ""), int(row.get("accepted_count", 0)),
                    int(row.get("padded_slots", 0)), int(row.get("rejected_future", 0)),
                    int(row.get("rejected_expired", 0)), int(row.get("rejected_duplicate", 0)),
                    int(row.get("segment_count", 0)), json.dumps(row.get("settlement", {}), sort_keys=True),
                    row.get("frozen_reason", ""), ts, ts, int(row.get("settled_at_ms", 0)),
                ),
            )
            self._event_locked(row["window_id"], "WINDOW_OPENED", {"window_start_ms": row["window_start_ms"], "window_end_ms": row["window_end_ms"]}, ts)

    def get_window(self, window_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM report_windows WHERE window_id = ?", (window_id,)).fetchone()
            return self._window_row_to_dict(row) if row is not None else None

    @staticmethod
    def _window_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        data["pad_to_multiple"] = bool(data["pad_to_multiple"])
        data["pin_state"] = json.loads(data.pop("pin_state_json") or "{}")
        data["settlement"] = json.loads(data.pop("settlement_json") or "{}")
        return data

    def list_windows(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM report_windows ORDER BY created_at_ms DESC, window_id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._window_row_to_dict(r) for r in rows]

    def stats(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute("SELECT status, COUNT(*) AS n FROM report_windows GROUP BY status").fetchall()
            stats = {"open": 0, "settled": 0, "frozen": 0, "total": 0}
            for r in rows:
                key = str(r["status"]).lower()
                if key == "open":
                    stats["open"] = int(r["n"])
                elif key == "settled":
                    stats["settled"] = int(r["n"])
                elif key == "frozen":
                    stats["frozen"] = int(r["n"])
                stats["total"] += int(r["n"])
            return stats

    def update_window_counters(
        self,
        window_id: str,
        *,
        accepted: int,
        padded: int,
        rejected_future: int,
        rejected_expired: int,
        rejected_duplicate: int,
        ts_ms: int | None = None,
    ) -> None:
        ts = ts_ms or now_ms()
        with self._lock:
            self._conn.execute(
                "UPDATE report_windows SET accepted_count=accepted_count+?, padded_slots=padded_slots+?, "
                "rejected_future=rejected_future+?, rejected_expired=rejected_expired+?, "
                "rejected_duplicate=rejected_duplicate+?, segment_count=segment_count+1, updated_at_ms=? "
                "WHERE window_id=?",
                (accepted, padded, rejected_future, rejected_expired, rejected_duplicate, ts, window_id),
            )

    def mark_settled(self, window_id: str, settlement: Mapping[str, Any], window_digest: str, ts_ms: int | None = None) -> None:
        ts = ts_ms or now_ms()
        with self._lock:
            self._conn.execute(
                "UPDATE report_windows SET status='SETTLED', settlement_json=?, window_digest=?, settled_at_ms=?, updated_at_ms=? "
                "WHERE window_id=?",
                (json.dumps(dict(settlement), sort_keys=True, ensure_ascii=False), window_digest, ts, ts, window_id),
            )
            self._event_locked(window_id, "WINDOW_SETTLED", {"window_digest": window_digest}, ts)

    def freeze_window(self, window_id: str, reason: str, ts_ms: int | None = None) -> bool:
        ts = ts_ms or now_ms()
        with self._lock:
            cur = self._conn.execute(
                "UPDATE report_windows SET status='FROZEN', frozen_reason=?, updated_at_ms=? "
                "WHERE window_id=? AND status != 'FROZEN'",
                (reason, ts, window_id),
            )
            changed = cur.rowcount > 0
            if changed:
                self._event_locked(window_id, "WINDOW_FROZEN", {"reason": reason}, ts)
            return changed

    def freeze_windows(self, window_ids: Iterable[str], reason: str) -> list[str]:
        frozen: list[str] = []
        for wid in dict.fromkeys(w for w in window_ids if w):
            if self.freeze_window(wid, reason):
                frozen.append(wid)
        return frozen

    # ---------------------------------------------------------------- segments
    def get_segment(self, window_id: str, segment_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM window_segments WHERE window_id=? AND segment_id=?", (window_id, segment_id)
            ).fetchone()
            return dict(row) if row is not None else None

    def get_segment_by_idempotency(self, idempotency_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM window_segments WHERE idempotency_key=?", (idempotency_key,)).fetchone()
            return dict(row) if row is not None else None

    def list_segments(self, window_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM window_segments WHERE window_id=? ORDER BY segment_seq ASC, received_at_ms ASC, segment_id ASC",
                (window_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def insert_segment(self, seg: Mapping[str, Any], ts_ms: int | None = None) -> None:
        ts = ts_ms or now_ms()
        with self._lock:
            self._conn.execute(
                "INSERT INTO window_segments (window_id, segment_id, segment_seq, idempotency_key, payload_digest, "
                "raw_count, accepted_count, padded_slots, rejected_future, rejected_expired, rejected_duplicate, received_at_ms) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    seg["window_id"], seg["segment_id"], int(seg.get("segment_seq", 0)), seg["idempotency_key"],
                    seg["payload_digest"], int(seg.get("raw_count", 0)), int(seg.get("accepted_count", 0)),
                    int(seg.get("padded_slots", 0)), int(seg.get("rejected_future", 0)),
                    int(seg.get("rejected_expired", 0)), int(seg.get("rejected_duplicate", 0)), ts,
                ),
            )
            self._event_locked(
                seg["window_id"], "SEGMENT_RECEIVED",
                {"segment_id": seg["segment_id"], "digest": seg["payload_digest"], "accepted": seg.get("accepted_count", 0)},
                ts,
            )

    # ---------------------------------------------------------------- readings
    def reading_key_exists(self, window_id: str, shard_id: str, sample_key: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM window_readings WHERE window_id=? AND shard_id=? AND sample_key=?",
                (window_id, shard_id, sample_key),
            ).fetchone()
            return row is not None

    def existing_dedup_keys(self, window_id: str) -> set[tuple[str, str]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT shard_id, sample_key FROM window_readings WHERE window_id=?", (window_id,)
            ).fetchall()
            return {(str(r["shard_id"]), str(r["sample_key"])) for r in rows}

    def insert_reading(self, window_id: str, shard_id: str, sample_key: str, segment_id: str,
                       event_ts_ms: int, payload: Mapping[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO window_readings (window_id, shard_id, sample_key, segment_id, event_ts_ms, payload_json) "
                "VALUES (?,?,?,?,?,?)",
                (window_id, shard_id, sample_key, segment_id, event_ts_ms, json.dumps(dict(payload), sort_keys=True)),
            )

    def insert_readings_batch(self, window_id: str, entries: Sequence[tuple[str, str, str, int, Mapping[str, Any]]]) -> int:
        """Insert many booked readings in one transaction; returns the number inserted."""
        if not entries:
            return 0
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                inserted = 0
                for shard_id, sample_key, segment_id, event_ts_ms, payload in entries:
                    cur = self._conn.execute(
                        "INSERT OR IGNORE INTO window_readings (window_id, shard_id, sample_key, segment_id, event_ts_ms, payload_json) "
                        "VALUES (?,?,?,?,?,?)",
                        (window_id, shard_id, sample_key, segment_id, event_ts_ms,
                         json.dumps(dict(payload), sort_keys=True)),
                    )
                    inserted += int(cur.rowcount or 0)
                self._conn.execute("COMMIT;")
                return inserted
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def fetch_readings(self, window_id: str) -> list[dict[str, Any]]:
        """Return booked readings as payload dicts with their originating segment id."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT segment_id, event_ts_ms, payload_json FROM window_readings WHERE window_id=?", (window_id,)
            ).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                item = json.loads(r["payload_json"])
                item["_origin_segment_id"] = str(r["segment_id"])
                out.append(item)
            return out

    def count_readings(self, window_id: str) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) AS n FROM window_readings WHERE window_id=?", (window_id,)).fetchone()["n"])

    # ------------------------------------------------------------ publications
    def record_publication(self, window_id: str, decision: Mapping[str, Any], detail: Mapping[str, Any] | None = None,
                            ts_ms: int | None = None) -> int:
        ts = ts_ms or now_ms()
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO window_publications (window_id, phase, action, alarm, provisional, risk, model_score, "
                "threshold, coverage, active_count, detail_json, created_at_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    window_id, str(decision.get("phase", "")), str(decision.get("action", "")),
                    1 if decision.get("alarm") else 0, 1 if decision.get("provisional") else 0,
                    float(decision.get("risk", 0.0)), float(decision.get("model_score", 0.0)),
                    float(decision.get("threshold", 0.0)), float(decision.get("coverage", 0.0)),
                    int(decision.get("active_count", 0)),
                    json.dumps(dict(detail or decision), sort_keys=True, ensure_ascii=False), ts,
                ),
            )
            return int(cur.lastrowid)

    def list_publications(self, window_id: str, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM window_publications WHERE window_id=? ORDER BY publication_id DESC LIMIT ?",
                (window_id, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def latest_publication_action(self, window_id: str, phase: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT action FROM window_publications WHERE window_id=? AND phase=? ORDER BY publication_id DESC LIMIT 1",
                (window_id, phase),
            ).fetchone()
            return str(row["action"]) if row is not None else None

    # ----------------------------------------------------------------- events
    def _event_locked(self, window_id: str, event_type: str, detail: Mapping[str, Any], ts_ms: int) -> None:
        self._conn.execute(
            "INSERT INTO window_events (window_id, event_type, detail_json, created_at_ms) VALUES (?,?,?,?)",
            (window_id, event_type, json.dumps(dict(detail), sort_keys=True, ensure_ascii=False), ts_ms),
        )

    def list_events(self, window_id: str, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM window_events WHERE window_id=? ORDER BY event_id DESC LIMIT ?", (window_id, limit)
            ).fetchall()
            return [dict(r) for r in rows]
