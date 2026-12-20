"""How loaded the worker's event loop is, reported to sdk-core.

sdk-core stops claiming new work while the worker is under pressure
(``WorkerConfig.max_loop_delay_ms``, ``max_queue_depth``, ``max_memory_bytes``,
``max_cpu``). It samples the process's CPU and memory itself; the event loop's
own signal comes from here. Every second the reporter sleeps on the loop and
measures how much later than asked it woke up (the loop delay), and counts the
callbacks waiting to run (the queue depth), then hands both to the host.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from orcher._proto import kernel_pb2

logger = logging.getLogger(__name__)

#: How often the loop is measured and reported. sdk-core counts a report for
#: ten seconds.
REPORT_EVERY = 1.0


def queue_depth(loop: asyncio.AbstractEventLoop) -> int:
    """The callbacks waiting to run on ``loop``; 0 for a loop that does not
    tell (uvloop keeps its queue out of reach)."""
    ready = getattr(loop, "_ready", None)
    try:
        return len(ready) if ready is not None else 0
    except TypeError:
        return 0


def pressure_report(loop_delay: float, depth: int) -> bytes:
    """An encoded ``Pressure`` of ``loop_delay`` seconds and ``depth``."""
    return kernel_pb2.Pressure(
        loop_delay_ms=max(0, round(loop_delay * 1000)),
        queue_depth=max(0, depth),
    ).SerializeToString()


async def report_pressure(host: Any, every: float | None = None) -> None:
    """Measure the running loop and report it to ``host`` every ``every``
    seconds (``REPORT_EVERY`` by default), until cancelled."""
    every = REPORT_EVERY if every is None else every
    loop = asyncio.get_running_loop()
    while True:
        asked = loop.time()
        await asyncio.sleep(every)
        delay = max(0.0, loop.time() - asked - every)
        try:
            host.report_pressure(pressure_report(delay, queue_depth(loop)))
        except Exception:
            logger.warning("Could not report the event loop's pressure", exc_info=True)
