import contextlib
import sqlite3
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

POOL = [f"192.168.77.{n}" for n in range(10, 14)]


@pytest.fixture
def client(tmp_path):
    # 短锁超时：测试里模拟的锁冲突不用等满生产默认的 5 秒。
    app = create_app(str(tmp_path / "drill.sqlite3"), POOL, db_timeout=0.2)
    with TestClient(app) as c:
        yield c


def state(client):
    return client.get("/api/state").json()


def addr(client, ip):
    return next(a for a in state(client)["addresses"] if a["ip"] == ip)


def lease(client, name="装机-01", mac=None, ip=None):
    resp = client.post("/api/leases", json={"device_name": name, "device_mac": mac, "ip": ip})
    assert resp.status_code == 200, resp.text
    return resp.json()


def conflict(client, ip, lease_id, note="静态设备占用"):
    resp = client.post("/api/conflicts", json={"ip": ip, "lease_id": lease_id, "note": note})
    return resp


def wait_for(predicate, timeout=5.0):
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


# ---------------------------------------------------------------- leasing
def test_lease_auto_allocation_and_explicit(client):
    first = lease(client, "装机-01", "aa:bb:cc:dd:ee:01")
    assert first["ip"] == "192.168.77.10"
    second = lease(client, "装机-02", ip="192.168.77.12")
    assert second["ip"] == "192.168.77.12"
    auto = lease(client, "装机-03")
    assert auto["ip"] == "192.168.77.11"  # lowest remaining free address


def test_leased_address_cannot_be_given_twice(client):
    lease(client, ip="192.168.77.10")
    resp = client.post("/api/leases", json={"device_name": "装机-02", "ip": "192.168.77.10"})
    assert resp.status_code == 409
    assert resp.json()["error"] == "address_unavailable"


def test_pool_exhaustion(client):
    for ip in POOL:
        lease(client, ip=ip)
    resp = client.post("/api/leases", json={"device_name": "装机-05"})
    assert resp.status_code == 409
    assert resp.json()["error"] == "pool_exhausted"


# -------------------------------------------------------------- conflicts
def test_current_lease_conflict_quarantines(client):
    l = lease(client, "装机-01", ip="192.168.77.10")
    resp = conflict(client, "192.168.77.10", l["lease_id"])
    assert resp.status_code == 200, resp.text
    a = addr(client, "192.168.77.10")
    assert a["state"] == "quarantined"
    assert a["lease_id"] is None
    history = [x for x in state(client)["leases"] if x["id"] == l["lease_id"]]
    assert history[0]["status"] == "withdrawn"
    assert history[0]["ended_at"]


def test_stale_lease_conflict_is_rejected(client):
    l1 = lease(client, "装机-01", ip="192.168.77.10")
    # Lease withdrawn by conflict; address re-leased after recheck.
    assert conflict(client, "192.168.77.10", l1["lease_id"]).status_code == 200
    start = client.post("/api/rechecks", json={"ip": "192.168.77.10", "delay_ms": 0})
    run_id = start.json()["id"]
    assert wait_for(lambda: addr(client, "192.168.77.10")["state"] == "available")
    l2 = lease(client, "装机-02", ip="192.168.77.10")

    resp = conflict(client, "192.168.77.10", l1["lease_id"])
    assert resp.status_code == 409
    assert resp.json()["error"] == "stale_lease"
    assert addr(client, "192.168.77.10")["state"] == "leased"
    assert addr(client, "192.168.77.10")["lease_id"] == l2["lease_id"]


def test_conflict_without_active_lease_rejected(client):
    resp = conflict(client, "192.168.77.10", "no-such-lease")
    assert resp.status_code == 409
    assert resp.json()["error"] == "no_active_lease"


def test_conflict_from_other_address_lease_rejected(client):
    l10 = lease(client, ip="192.168.77.10")
    lease(client, ip="192.168.77.11")
    resp = conflict(client, "192.168.77.11", l10["lease_id"])
    assert resp.status_code == 409
    assert resp.json()["error"] == "stale_lease"


# -------------------------------------------------------------- rechecks
def quarantine(client, ip="192.168.77.10"):
    l = lease(client, ip=ip)
    assert conflict(client, ip, l["lease_id"]).status_code == 200
    return l


def start_recheck(client, ip="192.168.77.10", outcome="clear", second=None, delay=0):
    resp = client.post(
        "/api/rechecks",
        json={"ip": ip, "outcome": outcome, "second_outcome": second, "delay_ms": delay},
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def test_both_probes_clean_returns_to_pool(client):
    quarantine(client)
    run = start_recheck(client)
    assert wait_for(lambda: addr(client, "192.168.77.10")["state"] == "available")
    a = addr(client, "192.168.77.10")
    assert a["recheck"]["status"] == "succeeded"
    assert a["recheck"]["probe1"] == "clear" and a["recheck"]["probe2"] == "clear"
    lease(client, "装机-02", ip="192.168.77.10")


@pytest.mark.parametrize(
    "outcome,second",
    [("occupied", "clear"), ("clear", "occupied"), ("no_reply", "clear"), ("clear", "error")],
)
def test_any_bad_probe_keeps_quarantine(client, outcome, second):
    quarantine(client)
    start_recheck(client, outcome=outcome, second=second)
    assert wait_for(lambda: (addr(client, "192.168.77.10")["recheck"] or {}).get("status") != "running")
    a = addr(client, "192.168.77.10")
    assert a["state"] == "quarantined"
    assert a["recheck"]["status"] == "failed"
    assert a["active_run_id"] is None


def test_recheck_requires_quarantine(client):
    resp = client.post("/api/rechecks", json={"ip": "192.168.77.10", "delay_ms": 0})
    assert resp.status_code == 409
    assert resp.json()["error"] == "not_quarantined"


def test_second_recheck_rejected_while_running(client):
    quarantine(client)
    first = start_recheck(client, delay=5000)
    resp = client.post("/api/rechecks", json={"ip": "192.168.77.10", "delay_ms": 0})
    assert resp.status_code == 409
    assert resp.json()["error"] == "recheck_in_progress"
    client.post(f"/api/rechecks/{first['id']}/cancel")


def test_cancel_keeps_quarantine_and_late_result_is_dropped(client):
    quarantine(client)
    run = start_recheck(client, delay=5000)
    resp = client.post(f"/api/rechecks/{run['id']}/cancel")
    assert resp.status_code == 200
    second = client.post(f"/api/rechecks/{run['id']}/cancel")
    assert second.status_code == 409
    store = client.app.state.store
    # Late results from the cancelled run must be dropped.
    assert store.record_probe(run["id"], 1, "clear") is False
    assert store.record_probe(run["id"], 2, "clear") is False
    assert addr(client, "192.168.77.10")["state"] == "quarantined"
    assert addr(client, "192.168.77.10")["recheck"]["status"] == "cancelled"


def test_cancel_with_long_delay_then_late_result(client):
    quarantine(client)
    run = start_recheck(client, delay=300)
    client.post(f"/api/rechecks/{run['id']}/cancel")
    import time

    time.sleep(0.8)  # the abandoned probe thread would have fired by now
    a = addr(client, "192.168.77.10")
    assert a["state"] == "quarantined"
    assert a["recheck"]["status"] == "cancelled"
    assert a["recheck"]["probe1"] is None


def test_restart_cancels_old_and_starts_new(client):
    quarantine(client)
    old = start_recheck(client, delay=5000)
    resp = client.post(
        f"/api/rechecks/{old['id']}/restart",
        json={"outcome": "clear", "second_outcome": "clear", "delay_ms": 0},
    )
    assert resp.status_code == 200, resp.text
    new = resp.json()
    assert new["ip"] == "192.168.77.10"
    assert wait_for(lambda: addr(client, "192.168.77.10")["state"] == "available")
    a = addr(client, "192.168.77.10")
    assert a["recheck"]["id"] == new["id"]
    assert a["recheck"]["status"] == "succeeded"
    store = client.app.state.store
    # The old run stays cancelled even when its stale probe arrives later.
    assert store.record_probe(old["id"], 1, "occupied") is False
    assert addr(client, "192.168.77.10")["state"] == "available"


def test_old_run_late_clean_result_cannot_lift_quarantine(client):
    """The core race: a cancelled clean recheck's late probes must not release."""
    quarantine(client)
    old = start_recheck(client, outcome="clear", second="clear", delay=5000)
    # Restart with bad outcomes so the address remains quarantined.
    resp = client.post(
        f"/api/rechecks/{old['id']}/restart",
        json={"outcome": "occupied", "second_outcome": "occupied", "delay_ms": 0},
    )
    assert resp.status_code == 200, resp.text
    new = resp.json()
    assert wait_for(lambda: (addr(client, "192.168.77.10")["recheck"] or {}).get("status") != "running")
    a = addr(client, "192.168.77.10")
    assert a["state"] == "quarantined"
    assert a["recheck"]["id"] == new["id"]
    assert a["recheck"]["status"] == "failed"
    # Now the cancelled run's late clean results arrive: must be dropped.
    store = client.app.state.store
    assert store.record_probe(old["id"], 1, "clear") is False
    assert store.record_probe(old["id"], 2, "clear") is False
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


def test_stale_clean_probes_after_failed_run_do_not_release(client):
    """A finished-but-failed run (no active run) ignores extra clean probes."""
    quarantine(client)
    run = start_recheck(client, outcome="occupied", second="clear", delay=0)
    assert wait_for(lambda: (addr(client, "192.168.77.10")["recheck"] or {}).get("status") == "failed")
    store = client.app.state.store
    assert store.record_probe(run["id"], 1, "clear") is False
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


def test_late_result_after_cancel_does_not_release(client):
    quarantine(client)
    run = start_recheck(client, delay=5000)
    resp = client.post(f"/api/rechecks/{run['id']}/cancel")
    assert resp.status_code == 200
    # Simulate both late probes arriving after cancellation.
    store = client.app.state.store
    assert store.record_probe(run["id"], 1, "clear") is False
    assert store.record_probe(run["id"], 2, "clear") is False
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


def test_restart_on_non_running_run_rejected(client):
    quarantine(client)
    run = start_recheck(client, delay=5000)
    client.post(f"/api/rechecks/{run['id']}/cancel")
    resp = client.post(
        f"/api/rechecks/{run['id']}/restart",
        json={"outcome": "clear", "second_outcome": "clear", "delay_ms": 0},
    )
    assert resp.status_code == 409
    assert resp.json()["error"] == "recheck_not_running"
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


def test_rejected_restart_does_not_touch_state(client):
    """A restart whose precondition fails must leave the existing run running."""
    quarantine(client)
    run = start_recheck(client, delay=5000)
    store = client.app.state.store
    # Simulate the active-run link disappearing between the two checks.
    store.conn.execute(
        "UPDATE addresses SET active_run_id = NULL WHERE ip = '192.168.77.10'"
    )
    try:
        store.restart_recheck(run["id"], "clear", "clear", 0)
    except Exception as exc:  # ConflictError
        assert getattr(exc, "code", "") == "not_quarantined"
    row = store.conn.execute("SELECT status FROM rechecks WHERE id = ?", (run["id"],)).fetchone()
    assert row["status"] == "running"  # not silently cancelled by the failed call
    client.post(f"/api/rechecks/{run['id']}/cancel")


@contextlib.contextmanager
def read_lock_held(db_path):
    """Hold an external read transaction (SHARED lock) on the database file."""
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.execute("BEGIN")
    conn.execute("SELECT * FROM addresses").fetchall()
    try:
        yield conn
    finally:
        conn.execute("ROLLBACK")
        conn.close()


def test_restart_save_failure_rolls_back_and_keeps_old_run(client):
    """读事务占锁导致重开保存失败：提示值班员，旧复查保留进度，
    失败的重开不会被之后的租约发放补写。"""
    quarantine(client)
    old = start_recheck(client, outcome="occupied", second="occupied", delay=60000)
    store = client.app.state.store
    # 旧复查已有第一笔探测进度。
    assert store.record_probe(old["id"], 1, "occupied") is True

    with read_lock_held(store.db_path):
        resp = client.post(
            f"/api/rechecks/{old['id']}/restart",
            json={"outcome": "clear", "second_outcome": "clear", "delay_ms": 0},
        )
        assert resp.status_code == 503
        assert resp.json()["error"] == "store_busy"
        assert "原复查继续有效" in resp.json()["message"]

    # 锁释放后：旧复查仍在运行且进度保留，没有产生新复查。
    a = addr(client, "192.168.77.10")
    assert a["state"] == "quarantined"
    assert a["active_run_id"] == old["id"]
    assert a["recheck"]["id"] == old["id"]
    assert a["recheck"]["status"] == "running"
    assert a["recheck"]["probe1"] == "occupied"

    # 给另一地址发租约，不得把这次失败的重开一起写入。
    lease(client, "装机-77", ip="192.168.77.11")
    rows = store.conn.execute(
        "SELECT id, status FROM rechecks WHERE ip = '192.168.77.10'"
    ).fetchall()
    assert [r["id"] for r in rows] == [old["id"]]
    assert rows[0]["status"] == "running"
    a = addr(client, "192.168.77.10")
    assert a["active_run_id"] == old["id"]
    assert a["recheck"]["status"] == "running"


def test_restart_save_failure_late_probe_still_handled_by_old_run(client):
    """等待保存期间到达的回包，在库恢复可写后仍由原复查处理。"""
    quarantine(client)
    old = start_recheck(client, outcome="clear", second="clear", delay=60000)
    store = client.app.state.store

    with read_lock_held(store.db_path):
        resp = client.post(
            f"/api/rechecks/{old['id']}/restart",
            json={"outcome": "occupied", "second_outcome": "occupied", "delay_ms": 0},
        )
        assert resp.status_code == 503
        assert resp.json()["error"] == "store_busy"

    # 库恢复可写后，旧复查的回包仍被它自己处理：两笔 clear 后地址回池。
    assert store.record_probe(old["id"], 1, "clear") is True
    assert store.record_probe(old["id"], 2, "clear") is True
    a = addr(client, "192.168.77.10")
    assert a["state"] == "available"
    assert a["recheck"]["id"] == old["id"]
    assert a["recheck"]["status"] == "succeeded"


def test_state_readable_while_restart_waits_for_lock(tmp_path):
    """保存等锁期间，/api/state 仍能立即返回最近一次提交的池状态；
    锁在超时前释放时，重开最终保存成功。"""
    app = create_app(str(tmp_path / "slow.sqlite3"), POOL, db_timeout=5.0)
    with TestClient(app) as client:
        quarantine(client)
        old = start_recheck(client, delay=60000)
        store = client.app.state.store
        outcome = {}

        def bg_restart():
            try:
                outcome["run"] = store.restart_recheck(old["id"], "clear", "clear", 0)
            except Exception as exc:  # pragma: no cover - 不应发生
                outcome["error"] = exc

        with read_lock_held(store.db_path):
            t = threading.Thread(target=bg_restart)
            t.start()
            time.sleep(0.3)  # 写线程正在等锁
            started = time.time()
            resp = client.get("/api/state")
            elapsed = time.time() - started
            assert resp.status_code == 200
            assert elapsed < 2.0  # 页面刷新未被保存操作卡住
            a = next(x for x in resp.json()["addresses"] if x["ip"] == "192.168.77.10")
            # 看到的是最近一次提交的状态：旧复查仍在运行，没有新复查。
            assert a["recheck"]["id"] == old["id"]
            assert a["recheck"]["status"] == "running"
        t.join(timeout=10)
        assert not t.is_alive()
        assert "run" in outcome  # 锁在超时前释放，重开保存成功
        a = addr(client, "192.168.77.10")
        assert a["active_run_id"] == outcome["run"]["id"]
        assert a["recheck"]["id"] == outcome["run"]["id"]


@pytest.mark.parametrize("outcome", ["bogus", ""])
def test_invalid_probe_outcome_rejected(client, outcome):
    quarantine(client)
    resp = client.post(
        "/api/rechecks",
        json={"ip": "192.168.77.10", "outcome": outcome, "delay_ms": 0},
    )
    assert resp.status_code == 400
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


def test_missing_probe_outcome_rejected(client):
    quarantine(client)
    resp = client.post("/api/rechecks", json={"ip": "192.168.77.10", "outcome": None})
    assert resp.status_code == 422
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


def test_waiting_probe_does_not_block_other_leases(client):
    quarantine(client, ip="192.168.77.10")
    start_recheck(client, ip="192.168.77.10", delay=5000)
    other = lease(client, "装机-09", ip="192.168.77.11")
    assert other["ip"] == "192.168.77.11"
    auto = lease(client, "装机-10")
    assert auto["ip"] == "192.168.77.12"
    assert addr(client, "192.168.77.10")["state"] == "quarantined"


# ---------------------------------------------------------- persistence
def test_restart_marks_unfinished_recheck_and_keeps_quarantine(tmp_path):
    from app.store import Store

    db = str(tmp_path / "persist.sqlite3")
    pool = ["192.168.77.10", "192.168.77.11"]
    store = Store(db, pool)
    lease_id = store.allocate_lease("装机-01", None, "192.168.77.10")["lease_id"]
    store.report_conflict("192.168.77.10", lease_id, "静态设备占用")
    run = store.start_recheck("192.168.77.10", "clear", "clear", 5000)
    store.close()

    reopened = Store(db, pool)
    assert reopened.recover_after_restart() == 1
    snap = reopened.snapshot()
    item = next(a for a in snap["addresses"] if a["ip"] == "192.168.77.10")
    assert item["state"] == "quarantined"
    assert item["active_run_id"] is None
    assert item["recheck"]["status"] == "interrupted"
    assert item["recheck"]["id"] == run["id"]

    # A fresh recheck can be started and complete after the restart.
    run2 = reopened.start_recheck("192.168.77.10", "clear", "clear", 0)
    reopened.record_probe(run2["id"], 1, "clear")
    reopened.record_probe(run2["id"], 2, "clear")
    item = next(a for a in reopened.snapshot()["addresses"] if a["ip"] == "192.168.77.10")
    assert item["state"] == "available"
    reopened.close()


def test_recheck_survives_restart_and_late_old_probe_ignored(tmp_path):
    from app.store import Store

    db = str(tmp_path / "persist2.sqlite3")
    pool = ["192.168.77.10"]
    s1 = Store(db, pool)
    lid = s1.allocate_lease("装机-01", None, "192.168.77.10")["lease_id"]
    s1.report_conflict("192.168.77.10", lid)
    old = s1.start_recheck("192.168.77.10", "clear", "clear", 100)
    s1.close()

    s2 = Store(db, pool)
    s2.recover_after_restart()
    assert s2.record_probe(old["id"], 1, "clear") is False
    item = next(a for a in s2.snapshot()["addresses"] if a["ip"] == "192.168.77.10")
    assert item["state"] == "quarantined"
    s2.close()
