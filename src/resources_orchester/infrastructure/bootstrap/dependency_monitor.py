"""
Availability of the external dependencies (PostgreSQL, Kafka) and the degraded-mode plan.

The lifespan checks every dependency ONCE at startup (each check bounded by
``HEALTH_CHECK_TIMEOUT_SECONDS``, all of them concurrently) and then keeps re-checking them
in a background task every ``HEALTH_RECHECK_INTERVAL_SECONDS``. The server always starts; what
is not available is reported and handled by its fallback:

* PostgreSQL unavailable or not configured: the endpoints that need it answer 503 right away
  (see ``get_database`` in bootstrap/dependencies.py), the outbox relay pauses and the Kafka
  consumer holds its messages until the database is back. ``/`` and ``/health`` keep working.
* Kafka unavailable (server-wide flag ``app.state.kafka_available`` is False): resources are still
  created; their events wait in the transactional outbox and the relay publishes them when Kafka is
  back, and the message of every resource created meanwhile is also written to the pending-messages
  folder (alternative messaging, see messaging/pending). The Kafka listener (consumer) is
  deactivated while the broker is not reachable and activated again when it is.

When a dependency comes back, the next check marks it available again: no restart needed.
"""
import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable, Dict, Mapping, Optional

logger = logging.getLogger(__name__)

POSTGRES = "postgres"
KAFKA = "kafka"

# Raises if the dependency is not usable; returns normally if it is.
Probe = Callable[[], Awaitable[None]]

_MAX_DETAIL_LENGTH = 300


@dataclass(frozen=True)
class DependencyStatus:
    name: str
    available: bool
    detail: str
    checked_at: Optional[datetime]       # None = never checked yet

    def as_dict(self) -> dict:
        return {"available": self.available, "detail": self.detail,
                "checked_at": self.checked_at.isoformat() if self.checked_at else None}


def _describe(error: BaseException) -> str:
    """One short line: driver errors can span several lines (and repeat themselves)."""
    if isinstance(error, TimeoutError):
        return "timed out"
    lines = str(error).strip().splitlines()
    text = lines[0].strip() if lines else ""
    name = type(error).__name__
    text = text if text.startswith(name) else f"{name}: {text}" if text else name
    return text[:_MAX_DETAIL_LENGTH]


class DependencyMonitor:
    """
    Keeps the last known status of each dependency. Application-scoped: created by the lifespan,
    stored in ``app.state.dependency_monitor``.

    * ``check`` / ``check_all`` run the probes now (bounded by ``timeout_seconds``).
    * ``run`` re-checks every ``interval_seconds`` (or sooner after ``request_check``) until cancelled.
    * ``is_available`` is cheap (no I/O): used on every request and by the background workers.
    * ``wait_until_available`` / ``wait_until_unavailable`` block until a dependency is available /
      lost (Kafka consumer, Kafka listener activation).
    * ``on_status`` (optional) receives every status the monitor records, starting with the initial
      "not checked yet" one, synchronously: whatever it updates (e.g. the server-wide
      ``app.state.kafka_available`` flag, see bootstrap/lifespan.py) is always the monitor's view.
    Status changes are logged once (warning when lost, info when recovered); repeated failures are not.
    """

    def __init__(self, probes: Mapping[str, Probe], timeout_seconds: float, interval_seconds: float,
                 on_status: Optional[Callable[[DependencyStatus], None]] = None):
        self._probes = dict(probes)
        self._on_status = on_status
        self._timeout = timeout_seconds
        self._interval = interval_seconds
        self._statuses: Dict[str, DependencyStatus] = {
            name: DependencyStatus(name, False, "not checked yet", None) for name in self._probes}
        self._available_events: Dict[str, asyncio.Event] = {name: asyncio.Event() for name in self._probes}
        self._unavailable_events: Dict[str, asyncio.Event] = {name: asyncio.Event() for name in self._probes}
        for event in self._unavailable_events.values():
            event.set()                   # unknown = not available until the first check says otherwise
        self._check_requested = asyncio.Event()
        if on_status is not None:
            for status in self._statuses.values():
                on_status(status)

    # --- queries (no I/O) ------------------------------------------------------------------

    def is_available(self, name: str) -> bool:
        return self._statuses[name].available

    def status(self, name: str) -> DependencyStatus:
        return self._statuses[name]

    def snapshot(self) -> Dict[str, DependencyStatus]:
        return dict(self._statuses)

    @property
    def degraded(self) -> bool:
        return not all(status.available for status in self._statuses.values())

    async def wait_until_available(self, name: str) -> None:
        await self._available_events[name].wait()

    async def wait_until_unavailable(self, name: str) -> None:
        await self._unavailable_events[name].wait()

    # --- checks ------------------------------------------------------------------------------

    async def check(self, name: str) -> DependencyStatus:
        try:
            await asyncio.wait_for(self._probes[name](), timeout=self._timeout)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            return self._record(DependencyStatus(name, False, _describe(error), datetime.now(timezone.utc)))
        return self._record(DependencyStatus(name, True, "ok", datetime.now(timezone.utc)))

    async def check_all(self) -> Dict[str, DependencyStatus]:
        await asyncio.gather(*(self.check(name) for name in self._probes))
        return self.snapshot()

    def request_check(self) -> None:
        """Something suggests a status changed (e.g. a connection error in a request): re-check now."""
        self._check_requested.set()

    async def run(self) -> None:
        """Background re-checks until the task is cancelled (application shutdown)."""
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._check_requested.wait(), timeout=self._interval)
            self._check_requested.clear()
            await self.check_all()

    def _record(self, new: DependencyStatus) -> DependencyStatus:
        old = self._statuses[new.name]
        self._statuses[new.name] = new
        if self._on_status is not None:
            self._on_status(new)
        if new.available:
            self._available_events[new.name].set()
            self._unavailable_events[new.name].clear()
        else:
            self._available_events[new.name].clear()
            self._unavailable_events[new.name].set()

        first_check = old.checked_at is None
        if not first_check and new.available != old.available:
            if new.available:
                logger.info("%s is available again: leaving degraded mode for it", new.name)
            else:
                logger.warning("%s became unavailable (%s): degraded mode for it", new.name, new.detail)
        return new
