"""Local "staging printer" used for paperless trial submissions.

A real print queue would live on another host and speak IPP; for the demo
two printers run inside the gateway process, each on its own loopback HTTP
port.  They deliberately accept *staging* jobs only:

* a job may be held for a configurable number of seconds before it is
  accepted (``accept_delay``), so the operator can practise cancelling a
  job while it is still queued;
* nothing is ever printed -- ``sheets_printed`` stays zero forever;
* accepted jobs can be revoked, queued jobs can be cancelled, and every
  finished job leaves a tombstone so that later queries of the same job
  id still get a definitive answer.

The HTTP surface is intentionally tiny and JSON-only:

================  =======  ===============================================
``POST /jobs``    enqueue  ``{"id": "...", "document": "..."}`` -> job
``GET  /jobs/<id>``        current job state
``DELETE /jobs/<id>``      cancel while queued / revoke once accepted
``GET  /queue``            queue depth + counters + accept delay
``GET  /health``           liveness probe
``POST /config``           change ``accept_delay`` at runtime
``POST /reset``            drop every job and reset the counters
================  =======  ===============================================
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Job lifecycle states.
PENDING = "pending"        # accepted by the HTTP layer, waiting in queue
ACCEPTED = "accepted"      # accept delay elapsed, taken by the queue
REVOKED = "revoked"        # DELETE after acceptance -> auto/manual revoke
CANCELLED = "cancelled"    # DELETE before acceptance -> removed from queue


@dataclass
class StagingJob:
    """One numbered staging job held by a printer."""

    id: str
    document: str
    enqueued_at: float
    accept_at: float
    state: str = PENDING
    detail: str = ""
    events: list[dict] = field(default_factory=list)

    def snapshot(self) -> dict:
        return {
            "id": self.id,
            "state": self.state,
            "detail": self.detail,
            "document": self.document,
            "enqueued_at": self.enqueued_at,
            "accept_at": self.accept_at,
            "events": list(self.events),
        }


class StagingPrinter:
    """Thread-safe in-memory staging queue exposed over HTTP."""

    def __init__(
        self,
        segment: str,
        host: str,
        port: int,
        accept_delay: float = 3.0,
    ) -> None:
        self.segment = segment
        self.host = host
        self.requested_port = port
        self._lock = threading.RLock()
        self._jobs: dict[str, StagingJob] = {}
        self._accept_delay = float(accept_delay)
        self.sheets_printed = 0          # always zero: staging never prints
        self.delivered = 0
        self._stop = threading.Event()
        self._httpd = ThreadingHTTPServer((host, port), _make_handler(self))
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name=f"staging-http-{segment}",
            kwargs={"poll_interval": 0.1},
            daemon=True,
        )
        self._worker = threading.Thread(
            target=self._accept_loop, name=f"staging-accept-{segment}", daemon=True
        )

    # ------------------------------------------------------------------ #
    @property
    def port(self) -> int:
        return self._httpd.server_address[1]

    def start(self) -> None:
        self._thread.start()
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        try:
            self._httpd.shutdown()
        except Exception:
            pass
        try:
            self._httpd.server_close()
        except Exception:
            pass
        self._thread.join(timeout=2)
        self._worker.join(timeout=2)

    # ------------------------------------------------------------------ #
    # Queue operations (all under one lock so accept/cancel cannot race)
    # ------------------------------------------------------------------ #
    def enqueue(self, job_id: str, document: str, now: float | None = None) -> dict:
        now = time.monotonic() if now is None else now
        with self._lock:
            existing = self._jobs.get(job_id)
            if existing is not None:
                # Same id always maps to the same single job, even across
                # retried HTTP deliveries.
                snap = existing.snapshot()
                snap["duplicate"] = True
                return snap
            delay = self._accept_delay
            job = StagingJob(
                id=job_id,
                document=document,
                enqueued_at=now,
                accept_at=now + max(0.0, delay),
            )
            job.events.append({"at": now, "event": "enqueued", "delay": delay})
            self._jobs[job_id] = job
            self.delivered += 1
            return job.snapshot()

    def get_job(self, job_id: str) -> dict | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return job.snapshot() if job is not None else None

    def remove(self, job_id: str, now: float | None = None) -> dict:
        """Cancel a queued job or revoke an accepted one.

        Returns a result dict carrying ``removed_from_queue``: when a
        DELETE arrives before acceptance this is only ``True`` once the
        job is confirmed gone from the pending queue, which is exactly the
        guarantee the "cleanup completed" UI state waits for.
        """
        now = time.monotonic() if now is None else now
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return {
                    "id": job_id,
                    "state": "unknown",
                    "removed_from_queue": True,
                    "detail": "no such job (nothing left in this queue)",
                }
            if job.state == PENDING:
                job.state = CANCELLED
                job.detail = "cancelled before acceptance; removed from queue"
                job.events.append({"at": now, "event": "cancelled"})
                result = job.snapshot()
                # The tombstone stays in self._jobs, but nothing with this
                # id remains in the pending queue -- verified under the same
                # lock the accept worker takes, so acceptance cannot race.
                result["removed_from_queue"] = not any(
                    j.id == job_id and j.state == PENDING
                    for j in self._jobs.values()
                )
                return result
            if job.state == ACCEPTED:
                job.state = REVOKED
                job.detail = "revoked after acceptance; no sheet was printed"
                job.events.append({"at": now, "event": "revoked"})
                result = job.snapshot()
                result["removed_from_queue"] = True
                return result
            # Already terminal: report the existing outcome unchanged.
            result = job.snapshot()
            result["removed_from_queue"] = True
            return result

    def set_accept_delay(self, seconds: float) -> None:
        with self._lock:
            self._accept_delay = max(0.0, float(seconds))

    def reset(self) -> None:
        with self._lock:
            self._jobs.clear()
            self.delivered = 0
            self.sheets_printed = 0

    def queue_snapshot(self) -> dict:
        now = time.monotonic()
        with self._lock:
            pending = [j.id for j in self._jobs.values() if j.state == PENDING]
            by_state: dict[str, int] = {}
            for job in self._jobs.values():
                by_state[job.state] = by_state.get(job.state, 0) + 1
            return {
                "segment": self.segment,
                "endpoint": f"http://{self.host}:{self.port}",
                "accept_delay": self._accept_delay,
                "pending": pending,
                "queue_depth": len(pending),
                "delivered": self.delivered,
                "sheets_printed": self.sheets_printed,
                "states": by_state,
                "now": now,
            }

    # ------------------------------------------------------------------ #
    def _accept_loop(self) -> None:
        """Promote pending jobs to accepted once their delay elapses."""
        while not self._stop.wait(0.1):
            now = time.monotonic()
            with self._lock:
                for job in self._jobs.values():
                    if job.state == PENDING and now >= job.accept_at:
                        job.state = ACCEPTED
                        job.detail = "accepted into staging queue (no printout)"
                        job.events.append({"at": now, "event": "accepted"})


def _make_handler(printer: StagingPrinter):
    class StagingHandler(BaseHTTPRequestHandler):
        server_version = "StagingPrinter/1.0"

        def log_message(self, *_args) -> None:  # silence default logging
            return

        def _send(self, status: int, payload: dict) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict | None:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                return {}
            try:
                return json.loads(self.rfile.read(length).decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                return None

        def do_GET(self) -> None:
            if self.path.rstrip("/") in ("/health", "/health/"):
                self._send(200, {"ok": True, "segment": printer.segment})
                return
            if self.path.rstrip("/") == "/queue":
                self._send(200, printer.queue_snapshot())
                return
            if self.path.startswith("/jobs/"):
                job_id = self.path[len("/jobs/"):].strip("/")
                snap = printer.get_job(job_id)
                if snap is None:
                    self._send(404, {"error": "job not found", "id": job_id})
                else:
                    self._send(200, snap)
                return
            self._send(404, {"error": "unknown path", "path": self.path})

        def do_POST(self) -> None:
            if self.path.rstrip("/") == "/jobs":
                payload = self._read_json()
                if payload is None:
                    self._send(400, {"error": "invalid JSON body"})
                    return
                job_id = str(payload.get("id") or "").strip()
                if not job_id:
                    self._send(400, {"error": "job id required"})
                    return
                document = str(payload.get("document") or "")
                try:
                    snap = printer.enqueue(job_id, document)
                except ValueError as exc:
                    self._send(400, {"error": str(exc)})
                    return
                self._send(200 if snap.get("duplicate") else 201, snap)
                return
            if self.path.rstrip("/") == "/config":
                payload = self._read_json()
                if payload is None or "accept_delay" not in payload:
                    self._send(400, {"error": "accept_delay required"})
                    return
                try:
                    printer.set_accept_delay(float(payload["accept_delay"]))
                except (TypeError, ValueError):
                    self._send(400, {"error": "accept_delay must be a number"})
                    return
                self._send(200, printer.queue_snapshot())
                return
            if self.path.rstrip("/") == "/reset":
                printer.reset()
                self._send(200, {"ok": True})
                return
            self._send(404, {"error": "unknown path", "path": self.path})

        def do_DELETE(self) -> None:
            if not self.path.startswith("/jobs/"):
                self._send(404, {"error": "unknown path", "path": self.path})
                return
            job_id = self.path[len("/jobs/"):].strip("/")
            if not job_id:
                self._send(400, {"error": "job id required"})
                return
            self._send(200, printer.remove(job_id))

    return StagingHandler
