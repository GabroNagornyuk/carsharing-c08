"""Service routes that are the same for every topic: GET /health and GET /ready."""

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from . import config, db, lifecycle
from .problems import Problem

router = APIRouter()


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: the process answers. No database call, so it stays fast under load."""
    return {"status": "ok", "instance": config.INSTANCE}


@router.get("/ready")
async def ready() -> JSONResponse:
    """Readiness: this instance may receive requests (database reachable, not shutting down)."""
    # 503 – Problem Details, як і всі помилки API (О1.3); state – причина для журналу й людини
    if lifecycle.is_draining():
        return Problem(503, "not-ready", "Instance is not ready", "shutting down (draining)",
                       headers={"Retry-After": "1"}, state="draining").response("/ready")
    if not await db.ping():
        return Problem(503, "not-ready", "Instance is not ready", "database unavailable",
                       headers={"Retry-After": "1"}, state="database-unavailable").response("/ready")
    return JSONResponse({"status": "ready", "instance": config.INSTANCE})
