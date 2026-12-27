"""Local backpressure before any API request. ResourceQuota is the cluster-wide ceiling."""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from weakref import WeakValueDictionary

logger = logging.getLogger(__name__)


@dataclass
class Slot:
    # Serialize adoption and cleanup of the same claim, not unrelated SDK calls.
    lock: threading.RLock = field(default_factory=threading.RLock)
    users: int = 0
    session: str | None = None
    generation: int = 0

    def check(self, generation: int) -> None:
        if generation != self.generation:
            raise RuntimeError("session deleted during sandbox acquisition")


class Admission:
    """Count distinct claims from reservation through cleanup, including slow starts.

    A second lease on a reserved claim needs no new slot. New claims wait in FIFO
    order, or get an immediate error with the default zero timeout.
    """

    def __init__(self, limit: int, timeout: int, namespace: str):
        self.limit, self.timeout, self.namespace = limit, timeout, namespace
        self._changed = threading.Condition()
        self._slots: dict[str, Slot] = {}
        self._queue: deque[object] = deque()
        # A lock outlives its last reservation while a sweep or delete is using it.
        self._lifecycle: WeakValueDictionary[str, Slot] = WeakValueDictionary()
        self._deleting: set[str] = set()

    def slot(self, claim: str) -> Slot:
        with self._changed:
            return self._lifecycle.setdefault(claim, Slot())

    def is_deleting(self, slot: Slot) -> bool:
        with self._changed:
            return slot.session in self._deleting

    @contextmanager
    def deleting(self, session: str):
        """Cancel waiters and starts, and drain any create already in the SDK before LIST."""
        with self._changed:
            if session in self._deleting:
                raise RuntimeError("session deletion already in progress")
            self._deleting.add(session)
            slots = [slot for slot in self._lifecycle.values() if slot.session == session]
            for slot in slots:
                slot.generation += 1
            self._changed.notify_all()
        try:
            for slot in slots:
                with slot.lock:
                    pass   # never wait for a lifecycle lock under the admission condition
            yield
        finally:
            with self._changed:
                self._deleting.remove(session)

    def reserve(self, claim: str, session: str | None = None) -> tuple[Slot, int]:
        ticket = object()
        started = time.monotonic()
        with self._changed:
            if session in self._deleting:
                raise RuntimeError("session deletion in progress")
            slot = self.slot(claim)
            slot.session = session
            generation = slot.generation
            if not self.limit:   # legacy: lifecycle locking without a budget
                return slot, generation
            self._queue.append(ticket)
            try:
                available = self._changed.wait_for(
                    lambda: generation != slot.generation or claim in self._slots
                    or (self._queue[0] is ticket and len(self._slots) < self.limit),
                    timeout=self.timeout,
                )
                slot.check(generation)
                if not available:
                    self._log("rejected", started)
                    raise TimeoutError(f"sandbox capacity exhausted in {self.namespace} (max_active={self.limit})")
                self._slots[claim] = slot
                slot.users += 1
                self._log("admitted", started)
                return slot, generation
            finally:
                self._queue.remove(ticket)
                self._changed.notify_all()

    def release(self, claim: str) -> None:
        with self._changed:
            if not self.limit:
                return
            slot = self._slots[claim]
            slot.users -= 1
            if not slot.users:
                del self._slots[claim]
                self._changed.notify_all()

    def _log(self, decision: str, started: float) -> None:
        logger.info("k8s_agent_sandbox: admission=%s namespace=%s active=%d queued=%d wait_ms=%.1f",
                    decision, self.namespace, len(self._slots), len(self._queue) - 1,
                    (time.monotonic() - started) * 1000)