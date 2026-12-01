"""Simulated ARP probing.

A recheck launches two probes.  Each probe waits ``delay_ms`` before "replying"
with the outcome configured on the drill page.  Probing happens on background
threads so a pending reply never blocks the rest of the pool from being leased.

When a recheck is cancelled its pending probes are abandoned; if a result still
arrives it is handed to the store which drops it because the run is no longer
current.
"""

from __future__ import annotations

import logging
import threading
import time

from .store import ConflictError, Store

log = logging.getLogger(__name__)


MAX_DELAY_MS = 60_000


class ProbeSimulator:
    def __init__(self, store: Store):
        self.store = store
        self._events: dict[str, threading.Event] = {}
        self._lock = threading.Lock()

    def launch(self, run: dict) -> None:
        event = threading.Event()
        with self._lock:
            self._events[run["id"]] = event
        thread = threading.Thread(
            target=self._run,
            args=(run["id"], run["outcome"], run["second_outcome"], run["delay_ms"], event),
            name=f"probe-{run['id'][:8]}",
            daemon=True,
        )
        thread.start()

    def abandon(self, run_id: str) -> None:
        with self._lock:
            event = self._events.pop(run_id, None)
        if event is not None:
            event.set()

    def _run(
        self,
        run_id: str,
        outcome: str,
        second_outcome: str,
        delay_ms: int,
        event: threading.Event,
    ) -> None:
        try:
            for index, result in ((1, outcome), (2, second_outcome)):
                if event.wait(self._delay_seconds(delay_ms)):
                    return
                if not self._record(run_id, index, result):
                    return
        finally:
            with self._lock:
                self._events.pop(run_id, None)

    def _record(self, run_id: str, index: int, result: str, attempts: int = 5) -> bool:
        """Record one probe reply, retrying while the database is unwritable.

        A reply that arrives while a save is waiting on a locked database must
        still be applied to its run once the database becomes writable again.
        """
        for attempt in range(attempts):
            try:
                return self.store.record_probe(run_id, index, result)
            except ConflictError as exc:
                if exc.code != "store_busy" or attempt == attempts - 1:
                    log.warning("探测回包写入失败，已放弃 (run=%s): %s", run_id[:8], exc.message)
                    return False
                time.sleep(0.3)
        return False

    @staticmethod
    def _delay_seconds(delay_ms: int) -> float:
        return max(0, min(int(delay_ms), MAX_DELAY_MS)) / 1000.0
