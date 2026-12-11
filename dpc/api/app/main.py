"""The `api` process: `uvicorn app.main:app --host 0.0.0.0 --port 8000`.

Where each lab plugs in (item numbers of the guide):
  Lab 1 (C08): rental_starts.py - receiver POST /v1/rental-starts, bounded queue, worker pool,
                    zone_cars resource under a row lock. TODO (O1.5, D1.4) optional items
  Lab 2 (C08): compute.py + integral.py - POST /v1/compute, GET /v1/compute/{id}, process pool,
                    shared-sum modes. TODO (D2.5, D2.6) optional items
  Lab 3 (C08): EXECUTION=ray - rental_starts.py dispatches the queue to Ray tasks (ray_tasks.py,
                    IN_FLIGHT_LIMIT), effects.py is the receiver (decision table, one transaction),
                    fault("after_effect_before_ack") in the task; D3.3 Idempotency-Key. TODO (D3.4)
  Lab 4 (C08): reports.py - POST /v1/reports/main/refresh starts spark/jobs/report.py through
                    spark-runner (RUNNER_URL), GET /v1/reports/main (published report + check against
                    the reference), /reference (plain Python, no Spark), /plan (plan and stage metrics)
  Lab 5 (C08): panel.py - GET /v1/panel (finalized windows written by spark/jobs/stream.py),
                    /v1/panel/batch (the same events and rules without Spark); rental_starts.py -
                    POST /v1/rental-starts/{id}/end (joint project: the end of a Web rental frees the car)
  Lab 6 (C08): coordination.py - the resource of the role car-lock: registration of the generation,
                    the fenced write POST /v1/car-locks, GET /v1/coordinator, /v1/history, /v1/history/check;
                    the coordinators are separate processes (dpc/coordinator, coordinator-a, coordinator-b)
Protect your /v1 routers with `dependencies=[Depends(auth.require_token)]`.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import compute, config, coordination, db, effects, middleware, panel, problems, rental_starts, reports, service
from .jsonlog import log


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    await rental_starts.start()
    await asyncio.to_thread(compute.start)
    log("api.started")

    yield

    # TODO (D1.4): stop accepting, process what was accepted, then stop the workers
    await rental_starts.stop()
    compute.stop()
    await db.close_pool()
    log("api.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
app.add_middleware(
    CORSMiddleware,
    allow_origins=config.CLIENT_ORIGINS,
    allow_methods=["*"],
    allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
    expose_headers=["Location", "Retry-After", "X-Request-ID", "Idempotent-Replayed"],
)
problems.install(app)
app.include_router(service.router)
app.include_router(rental_starts.router)
app.include_router(effects.router)
app.include_router(compute.router)
app.include_router(reports.router)
app.include_router(panel.router)
app.include_router(coordination.router)
