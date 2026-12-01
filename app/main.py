from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from .probes import MAX_DELAY_MS, ProbeSimulator
from .store import DEFAULT_POOL, ConflictError, Store, PROBE_RESULTS

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = os.environ.get("DRILL_DB", str(BASE_DIR.parent / "data" / "drill.sqlite3"))
POOL = [ip.strip() for ip in os.environ.get("DRILL_POOL", "").split(",") if ip.strip()] or DEFAULT_POOL


class LeaseIn(BaseModel):
    device_name: str = Field(min_length=1, max_length=80)
    device_mac: str | None = Field(default=None, max_length=80)
    ip: str | None = None


class ConflictIn(BaseModel):
    ip: str
    lease_id: str
    note: str | None = Field(default=None, max_length=200)


class RecheckIn(BaseModel):
    ip: str
    outcome: str = "clear"
    second_outcome: str | None = None
    delay_ms: int = Field(default=1500, ge=0, le=MAX_DELAY_MS)


class RestartIn(BaseModel):
    outcome: str = "clear"
    second_outcome: str | None = None
    delay_ms: int = Field(default=1500, ge=0, le=MAX_DELAY_MS)


def create_app(
    db_path: str | None = None,
    pool: list[str] | None = None,
    db_timeout: float = 5.0,
) -> FastAPI:
    store = Store(db_path or DB_PATH, pool or POOL, timeout=db_timeout)
    store.recover_after_restart()
    probes = ProbeSimulator(store)

    app = FastAPI(title="DHCP 冲突隔离演练台")
    app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
    templates = Jinja2Templates(directory=BASE_DIR / "templates")

    app.state.store = store
    app.state.probes = probes

    def fail(exc: ConflictError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.code, "message": exc.message},
        )

    def check_outcome(value: str | None) -> str:
        if value not in PROBE_RESULTS:
            raise HTTPException(status_code=400, detail=f"未知探测结果：{value}")
        return value

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request):
        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "probe_results": [
                    ("clear", "正常结束，未见占用"),
                    ("occupied", "探测发现占用"),
                    ("no_reply", "未收到回包"),
                    ("error", "探测异常结束"),
                ],
                "max_delay_ms": MAX_DELAY_MS,
            },
        )

    @app.get("/api/state")
    def state():
        return store.snapshot()

    @app.post("/api/leases")
    def create_lease(payload: LeaseIn):
        try:
            return store.allocate_lease(payload.device_name, payload.device_mac, payload.ip)
        except ConflictError as exc:
            return fail(exc)

    @app.post("/api/conflicts")
    def report_conflict(payload: ConflictIn):
        try:
            return store.report_conflict(payload.ip, payload.lease_id, payload.note)
        except ConflictError as exc:
            return fail(exc)

    @app.post("/api/rechecks")
    def start_recheck(payload: RecheckIn):
        check_outcome(payload.outcome)
        second = payload.second_outcome or payload.outcome
        check_outcome(second)
        try:
            run = store.start_recheck(payload.ip, payload.outcome, second, payload.delay_ms)
        except ConflictError as exc:
            return fail(exc)
        probes.launch(run)
        return run

    @app.post("/api/rechecks/{run_id}/cancel")
    def cancel_recheck(run_id: str):
        try:
            run = store.cancel_recheck(run_id)
        except ConflictError as exc:
            return fail(exc)
        probes.abandon(run_id)
        return run

    @app.post("/api/rechecks/{run_id}/restart")
    def restart_recheck(run_id: str, payload: RestartIn):
        check_outcome(payload.outcome)
        second = payload.second_outcome or payload.outcome
        check_outcome(second)
        try:
            run = store.restart_recheck(run_id, payload.outcome, second, payload.delay_ms)
        except ConflictError as exc:
            return fail(exc)
        probes.abandon(run_id)
        probes.launch(run)
        return run

    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    return app


app = create_app()
