"""Controlled failures (see docs/dpc-details.md).

Put `fault("after_effect_before_ack")` exactly where the failure must happen. With
FAULTS=on and the file /faults/<place> present the process removes the file, writes the
log line `fault.hit` and dies at once: no finally blocks, no graceful shutdown. Docker
restarts it (restart: unless-stopped). Where to put each call is part of the lab.

The file is taken by removing it, one atomic operation: of several processes that reach the
place together only one succeeds, the others go on. A separate "exists?" check before the
removal would let two of them pass it and both die.
"""

import json
import os
from datetime import UTC, datetime
from pathlib import Path

from . import config
from .jsonlog import log


def fault(place: str) -> None:
    if not config.FAULTS:
        return
    try:
        (Path(config.FAULT_DIR) / place).unlink()  # once: after the restart the system works normally
    except FileNotFoundError:
        return  # not armed, or another process took it first
    log("fault.hit", place=place)
    _to_container_log(place)
    os._exit(1)


def _to_container_log(place: str) -> None:
    """У вузлі Ray stdout задачі йде у файли Ray (/tmp/ray/.../worker-*.out) і до api – з префіксом
    «(start_rental pid=…)», а процес гине раніше, ніж Ray їх перешле. Тому той самий рядок JSON
    пишемо ще й у stdout головного процесу контейнера: його показує `docker compose logs`."""
    try:
        mine, main = os.fstat(1), os.stat("/proc/1/fd/1")
        if (mine.st_dev, mine.st_ino) == (main.st_dev, main.st_ino):
            return  # stdout процесу вже і є журналом контейнера
    except OSError:
        return
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds"), "instance": config.INSTANCE,
            "event": "fault.hit", "place": place, "pid": os.getpid()}
    try:
        with open("/proc/1/fd/1", "a", encoding="utf-8") as out:
            out.write(json.dumps(line, ensure_ascii=False) + "\n")
    except OSError:
        pass
