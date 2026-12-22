"""A limit on a whole request, which ``requests`` cannot give: its timeout applies
to each read, so a server that answers a byte at a time never reaches it.
"""

from __future__ import annotations

import queue
import threading
from collections.abc import Callable
from typing import Any

import requests

# requests given up on and still stuck: past this, no new one is started
_MOST_ABANDONED = 4


class _Worker:
    def __init__(self) -> None:
        self.jobs: queue.SimpleQueue[Any] = queue.SimpleQueue()
        self.thread = threading.Thread(target=self._run, name="logtide-request", daemon=True)
        self.thread.start()

    def _run(self) -> None:
        while (job := self.jobs.get()) is not None:
            function, outcome, done = job
            try:
                outcome.append((True, function()))
            except BaseException as error:  # noqa: BLE001  # handed to the caller
                outcome.append((False, error))
            done.set()
            del job, function, outcome, done


class Deadline:
    """Runs one request at a time on a thread of its own and waits only so long.

    One that does not come back is abandoned: the thread ends when it does.
    """

    def __init__(self) -> None:
        self._worker: _Worker | None = None
        self._abandoned: list[threading.Thread] = []
        self.on_abandon: Callable[[], None] | None = None

    def start(self) -> None:
        """Ahead of time: a thread cannot be started once the interpreter ends."""
        if self._worker is None:
            try:
                self._worker = _Worker()
            except RuntimeError:
                pass

    def call(self, function: Callable[[], Any], timeout: float) -> Any:
        self.start()
        worker = self._worker
        if worker is None:  # the interpreter is ending: without the limit
            return function()
        self._abandoned = [thread for thread in self._abandoned if thread.is_alive()]
        if len(self._abandoned) >= _MOST_ABANDONED:
            raise requests.Timeout("earlier requests are still stuck")
        outcome: list[tuple[bool, Any]] = []
        done = threading.Event()
        worker.jobs.put((function, outcome, done))
        if not done.wait(timeout):
            worker.jobs.put(None)
            self._abandoned.append(worker.thread)
            self._worker = None
            if self.on_abandon is not None:
                self.on_abandon()  # a new session: that one holds the stuck connection
            raise requests.Timeout("the request did not finish in time")
        succeeded, value = outcome[0]
        if succeeded:
            return value
        raise value

    def stop(self) -> None:
        if self._worker is not None:
            self._worker.jobs.put(None)
            self._worker = None
