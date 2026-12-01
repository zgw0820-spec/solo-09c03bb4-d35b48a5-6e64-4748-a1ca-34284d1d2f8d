"""SQLite-backed state for the DHCP conflict/quarantine drill.

State machine per address:

    available --lease--> leased --conflict(current lease only)--> quarantined
    quarantined --recheck (both probes clean)--> available
    quarantined --recheck (any probe occupied / not finished)--> quarantined

A recheck run is identified by an id.  Probe results are only applied while the
run is still ``running`` *and* it is still the address's active run, so results
from a cancelled/superseded run can never lift a quarantine.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from typing import Iterable

STATE_AVAILABLE = "available"
STATE_LEASED = "leased"
STATE_QUARANTINED = "quarantined"

LEASE_ACTIVE = "active"
LEASE_WITHDRAWN = "withdrawn"

RUN_RUNNING = "running"
RUN_SUCCEEDED = "succeeded"
RUN_FAILED = "failed"
RUN_CANCELLED = "cancelled"
RUN_INTERRUPTED = "interrupted"

PROBE_CLEAR = "clear"
PROBE_OCCUPIED = "occupied"
PROBE_NO_REPLY = "no_reply"
PROBE_ERROR = "error"

OUTCOMES = {PROBE_CLEAR, PROBE_OCCUPIED, PROBE_NO_REPLY, PROBE_ERROR}
PROBE_RESULTS = {PROBE_CLEAR, PROBE_OCCUPIED, PROBE_NO_REPLY, PROBE_ERROR}

DEFAULT_POOL = [f"192.168.77.{n}" for n in range(10, 20)]

SCHEMA = """
CREATE TABLE IF NOT EXISTS addresses (
    ip              TEXT PRIMARY KEY,
    state           TEXT NOT NULL,
    lease_id        TEXT,
    device_name     TEXT,
    device_mac      TEXT,
    leased_at       TEXT,
    quarantined_at  TEXT,
    quarantine_note TEXT,
    active_run_id   TEXT,
    updated_at      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    id          TEXT PRIMARY KEY,
    ip          TEXT NOT NULL,
    device_name TEXT NOT NULL,
    device_mac  TEXT,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    ended_at    TEXT
);
CREATE TABLE IF NOT EXISTS rechecks (
    id             TEXT PRIMARY KEY,
    ip             TEXT NOT NULL,
    status         TEXT NOT NULL,
    outcome        TEXT NOT NULL,
    second_outcome TEXT NOT NULL,
    delay_ms       INTEGER NOT NULL,
    probe1         TEXT,
    probe2         TEXT,
    detail         TEXT,
    created_at     TEXT NOT NULL,
    finished_at    TEXT
);
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ip_sort_key(ip: str) -> tuple[int, ...]:
    return tuple(int(part) for part in ip.split("."))


class ConflictError(Exception):
    """Raised for an operation that is not allowed in the current state."""

    def __init__(self, code: str, message: str, status_code: int = 409):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


class Store:
    def __init__(self, db_path: str, pool: Iterable[str] = DEFAULT_POOL):
        self.db_path = db_path
        self.pool = sorted({ip for ip in pool}, key=ip_sort_key)
        self.lock = threading.RLock()
        if db_path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        with self.lock:
            self.conn.executescript(SCHEMA)
            self._seed_pool()
            self.conn.commit()

    # ---------------------------------------------------------------- helpers
    def _seed_pool(self) -> None:
        now = utcnow()
        for ip in self.pool:
            self.conn.execute(
                "INSERT OR IGNORE INTO addresses (ip, state, updated_at) VALUES (?, ?, ?)",
                (ip, STATE_AVAILABLE, now),
            )

    def _address(self, ip: str) -> sqlite3.Row:
        row = self.conn.execute("SELECT * FROM addresses WHERE ip = ?", (ip,)).fetchone()
        if row is None:
            raise ConflictError("unknown_address", f"{ip} 不在 DHCP 池内", 404)
        return row

    def _recheck(self, run_id: str) -> sqlite3.Row:
        row = self.conn.execute("SELECT * FROM rechecks WHERE id = ?", (run_id,)).fetchone()
        if row is None:
            raise ConflictError("unknown_recheck", f"复查 {run_id} 不存在", 404)
        return row

    def _leases_by_ip(self, ip: str) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM leases WHERE ip = ? ORDER BY created_at DESC", (ip,)
        ).fetchall()

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    # ------------------------------------------------------------- operations
    def recover_after_restart(self) -> int:
        """Unfinished rechecks must be redone; quarantine stays in force."""
        with self.lock:
            rows = self.conn.execute(
                "SELECT id, ip FROM rechecks WHERE status = ?", (RUN_RUNNING,)
            ).fetchall()
            for row in rows:
                self.conn.execute(
                    "UPDATE rechecks SET status = ?, finished_at = ?, "
                    "detail = '服务重启，复查未完成，须重做' WHERE id = ?",
                    (RUN_INTERRUPTED, utcnow(), row["id"]),
                )
                self.conn.execute(
                    "UPDATE addresses SET active_run_id = NULL, updated_at = ? "
                    "WHERE ip = ? AND active_run_id = ? AND state = ?",
                    (utcnow(), row["ip"], row["id"], STATE_QUARANTINED),
                )
            self.conn.commit()
            return len(rows)

    def allocate_lease(
        self, device_name: str, device_mac: str | None = None, ip: str | None = None
    ) -> dict:
        name = device_name.strip()
        if not name:
            raise ConflictError("invalid_device", "设备名不能为空", 400)
        with self.lock:
            if ip is not None:
                row = self._address(ip)
                if row["state"] != STATE_AVAILABLE:
                    raise ConflictError(
                        "address_unavailable",
                        f"{ip} 当前状态为 {row['state']}，不能发放",
                    )
                target = ip
            else:
                free = self.conn.execute(
                    "SELECT ip FROM addresses WHERE state = ?", (STATE_AVAILABLE,)
                ).fetchall()
                if not free:
                    raise ConflictError("pool_exhausted", "池中没有可发放的地址")
                target = sorted((r["ip"] for r in free), key=ip_sort_key)[0]

            lease_id = uuid.uuid4().hex
            now = utcnow()
            self.conn.execute(
                "INSERT INTO leases (id, ip, device_name, device_mac, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (lease_id, target, name, device_mac, LEASE_ACTIVE, now),
            )
            self.conn.execute(
                "UPDATE addresses SET state = ?, lease_id = ?, device_name = ?, "
                "device_mac = ?, leased_at = ?, quarantined_at = NULL, "
                "quarantine_note = NULL, active_run_id = NULL, updated_at = ? "
                "WHERE ip = ?",
                (STATE_LEASED, lease_id, name, device_mac, now, now, target),
            )
            self.conn.commit()
            return {
                "lease_id": lease_id,
                "ip": target,
                "device_name": name,
                "device_mac": device_mac,
                "leased_at": now,
            }

    def report_conflict(self, ip: str, lease_id: str, note: str | None = None) -> dict:
        """Withdraw the *current* active lease and quarantine the address."""
        with self.lock:
            row = self._address(ip)
            if row["state"] != STATE_LEASED or row["lease_id"] is None:
                raise ConflictError(
                    "no_active_lease", f"{ip} 当前没有生效中的租约，不能报冲突"
                )
            if lease_id != row["lease_id"]:
                raise ConflictError(
                    "stale_lease",
                    f"租约 {lease_id} 不是 {ip} 的现行租约，冲突回报已拒绝",
                )
            lease = self.conn.execute(
                "SELECT * FROM leases WHERE id = ?", (lease_id,)
            ).fetchone()
            if lease is None or lease["status"] != LEASE_ACTIVE or lease["ip"] != ip:
                raise ConflictError(
                    "stale_lease", f"租约 {lease_id} 已失效，冲突回报已拒绝"
                )
            now = utcnow()
            self.conn.execute(
                "UPDATE leases SET status = ?, ended_at = ? WHERE id = ?",
                (LEASE_WITHDRAWN, now, lease_id),
            )
            self.conn.execute(
                "UPDATE addresses SET state = ?, lease_id = NULL, device_name = NULL, "
                "device_mac = NULL, leased_at = NULL, quarantined_at = ?, "
                "quarantine_note = ?, active_run_id = NULL, updated_at = ? WHERE ip = ?",
                (STATE_QUARANTINED, now, note, now, ip),
            )
            self.conn.commit()
            return {"ip": ip, "state": STATE_QUARANTINED, "lease_id": lease_id, "quarantined_at": now}

    def start_recheck(
        self, ip: str, outcome: str, second_outcome: str | None, delay_ms: int
    ) -> dict:
        with self.lock:
            row = self._address(ip)
            if row["state"] != STATE_QUARANTINED:
                raise ConflictError("not_quarantined", f"{ip} 未处于隔离状态，无需复查")
            if row["active_run_id"] is not None:
                current = self.conn.execute(
                    "SELECT status FROM rechecks WHERE id = ?", (row["active_run_id"],)
                ).fetchone()
                if current is not None and current["status"] == RUN_RUNNING:
                    raise ConflictError(
                        "recheck_in_progress",
                        "该地址已有进行中的复查，请先取消再重开",
                    )
            run_id = uuid.uuid4().hex
            now = utcnow()
            self.conn.execute(
                "INSERT INTO rechecks (id, ip, status, outcome, second_outcome, delay_ms, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (run_id, ip, RUN_RUNNING, outcome, second_outcome or outcome, delay_ms, now),
            )
            self.conn.execute(
                "UPDATE addresses SET active_run_id = ?, updated_at = ? WHERE ip = ?",
                (run_id, now, ip),
            )
            self.conn.commit()
            return dict(self.conn.execute("SELECT * FROM rechecks WHERE id = ?", (run_id,)).fetchone())

    def cancel_recheck(self, run_id: str) -> dict:
        with self.lock:
            run = self._recheck(run_id)
            if run["status"] != RUN_RUNNING:
                raise ConflictError(
                    "recheck_not_running", f"复查 {run_id} 当前状态为 {run['status']}，无法取消"
                )
            now = utcnow()
            self.conn.execute(
                "UPDATE rechecks SET status = ?, finished_at = ?, detail = '已取消，稍后到达的旧探测结果将被丢弃' "
                "WHERE id = ?",
                (RUN_CANCELLED, now, run_id),
            )
            row = self.conn.execute("SELECT ip, active_run_id FROM addresses WHERE ip = ?", (run["ip"],)).fetchone()
            if row is not None and row["active_run_id"] == run_id:
                self.conn.execute(
                    "UPDATE addresses SET active_run_id = NULL, updated_at = ? WHERE ip = ?",
                    (now, run["ip"]),
                )
            self.conn.commit()
            return dict(self.conn.execute("SELECT * FROM rechecks WHERE id = ?", (run_id,)).fetchone())

    def restart_recheck(
        self,
        run_id: str,
        outcome: str,
        second_outcome: str | None,
        delay_ms: int,
    ) -> dict:
        """Cancel the given run and open a fresh one for the same address in one step."""
        with self.lock:
            run = self._recheck(run_id)
            if run["status"] != RUN_RUNNING:
                raise ConflictError(
                    "recheck_not_running", f"复查 {run_id} 当前状态为 {run['status']}，无法重开"
                )
            ip = run["ip"]
            addr = self.conn.execute(
                "SELECT state, active_run_id FROM addresses WHERE ip = ?", (ip,)
            ).fetchone()
            if (
                addr is None
                or addr["state"] != STATE_QUARANTINED
                or addr["active_run_id"] != run_id
            ):
                raise ConflictError("not_quarantined", f"{ip} 未处于隔离状态，无法重开复查")
            now = utcnow()
            self.conn.execute(
                "UPDATE rechecks SET status = ?, finished_at = ?, detail = '已被新复查取代，旧探测结果将被丢弃' WHERE id = ?",
                (RUN_CANCELLED, now, run_id),
            )
            new_id = uuid.uuid4().hex
            self.conn.execute(
                "INSERT INTO rechecks (id, ip, status, outcome, second_outcome, delay_ms, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (new_id, ip, RUN_RUNNING, outcome, second_outcome or outcome, delay_ms, now),
            )
            self.conn.execute(
                "UPDATE addresses SET active_run_id = ?, updated_at = ? WHERE ip = ?",
                (new_id, now, ip),
            )
            self.conn.commit()
            return dict(self.conn.execute("SELECT * FROM rechecks WHERE id = ?", (new_id,)).fetchone())

    def record_probe(self, run_id: str, index: int, result: str) -> bool:
        """Apply a probe result only if the run is still current and running.

        Returns False when the result is stale (cancelled / superseded run),
        in which case nothing is written and the quarantine is untouched.
        """
        if result not in PROBE_RESULTS:
            raise ConflictError("invalid_probe_result", f"未知探测结果 {result}", 400)
        if index not in (1, 2):
            raise ConflictError("invalid_probe_index", "探测序号只能是 1 或 2", 400)
        with self.lock:
            run = self._recheck(run_id)
            if run["status"] != RUN_RUNNING:
                return False
            addr = self.conn.execute(
                "SELECT state, active_run_id FROM addresses WHERE ip = ?", (run["ip"],)
            ).fetchone()
            if (
                addr is None
                or addr["active_run_id"] != run_id
                or addr["state"] != STATE_QUARANTINED
            ):
                # A newer run has taken over, or the address is no longer
                # quarantined: this result belongs to a stale run.
                return False
            self.conn.execute(
                f"UPDATE rechecks SET probe{index} = ? WHERE id = ?", (result, run_id)
            )
            updated = self.conn.execute(
                "SELECT * FROM rechecks WHERE id = ?", (run_id,)
            ).fetchone()
            if updated["probe1"] is not None and updated["probe2"] is not None:
                self._finish_run(updated)
            else:
                self.conn.commit()
            return True

    def _finish_run(self, run: sqlite3.Row) -> None:
        now = utcnow()
        clean = run["probe1"] == PROBE_CLEAR and run["probe2"] == PROBE_CLEAR
        if clean:
            self.conn.execute(
                "UPDATE rechecks SET status = ?, finished_at = ?, detail = '两次探测均正常结束且未见占用，地址已回池' WHERE id = ?",
                (RUN_SUCCEEDED, now, run["id"]),
            )
            self.conn.execute(
                "UPDATE addresses SET state = ?, quarantined_at = NULL, quarantine_note = NULL, "
                "active_run_id = NULL, updated_at = ? WHERE ip = ? AND active_run_id = ?",
                (STATE_AVAILABLE, now, run["ip"], run["id"]),
            )
        else:
            reasons = []
            for label, value in (("第一次", run["probe1"]), ("第二次", run["probe2"])):
                if value == PROBE_OCCUPIED:
                    reasons.append(f"{label}探测发现占用")
                elif value == PROBE_NO_REPLY:
                    reasons.append(f"{label}探测未收到回包")
                elif value == PROBE_ERROR:
                    reasons.append(f"{label}探测异常结束")
            detail = "；".join(reasons) or "探测未通过"
            self.conn.execute(
                "UPDATE rechecks SET status = ?, finished_at = ?, detail = ? WHERE id = ?",
                (RUN_FAILED, now, detail + "，地址继续隔离", run["id"]),
            )
            self.conn.execute(
                "UPDATE addresses SET active_run_id = NULL, updated_at = ? WHERE ip = ? AND active_run_id = ?",
                (now, run["ip"], run["id"]),
            )
        self.conn.commit()

    def snapshot(self) -> dict:
        with self.lock:
            addresses = self.conn.execute("SELECT * FROM addresses").fetchall()
            rechecks = self.conn.execute(
                "SELECT * FROM rechecks ORDER BY rowid DESC"
            ).fetchall()
            leases = self.conn.execute(
                "SELECT * FROM leases ORDER BY rowid DESC"
            ).fetchall()
        latest_by_ip: dict[str, dict] = {}
        for run in rechecks:  # already newest-first
            latest_by_ip.setdefault(run["ip"], dict(run))

        items = []
        for row in sorted(addresses, key=lambda r: ip_sort_key(r["ip"])):
            item = {
                "ip": row["ip"],
                "state": row["state"],
                "lease_id": row["lease_id"],
                "device_name": row["device_name"],
                "device_mac": row["device_mac"],
                "leased_at": row["leased_at"],
                "quarantined_at": row["quarantined_at"],
                "quarantine_note": row["quarantine_note"],
                "active_run_id": row["active_run_id"],
                "recheck": latest_by_ip.get(row["ip"]),
            }
            items.append(item)
        counts = {state: 0 for state in (STATE_AVAILABLE, STATE_LEASED, STATE_QUARANTINED)}
        for item in items:
            counts[item["state"]] = counts.get(item["state"], 0) + 1
        return {
            "addresses": items,
            "leases": [dict(r) for r in leases],
            "counts": counts,
            "pool_size": len(items),
        }
