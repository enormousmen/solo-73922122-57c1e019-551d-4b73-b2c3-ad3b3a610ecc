"""Staging-job delivery manager sitting on top of the DNS-SD store.

The discovery page uses this manager to verify that a newly configured
print queue really accepts jobs, without consuming any paper.  Every
delivery follows a full DNS-SD record chain:

1. pick an *instance* that is currently published with a complete chain
   (PTR + SRV + TXT + A) on one segment, via :class:`RecordStore`;
2. derive the printer endpoint from the SRV target/port and the target's
   A record -- the chain, not a typed-in URL, decides where the job goes;
3. POST a numbered staging job over HTTP to the local staging printer;
4. poll the job and, once accepted, revoke it automatically; the operator
   may also cancel while it is still waiting.

Two guarantees shape the implementation:

* **One id, one job.**  A job id is the idempotency key.  Retrying a
  submission never creates a second job, neither in the manager nor on
  the printer (the printer also dedupes, as defence in depth).
* **Pinned endpoint.**  The endpoint resolved at submission time is kept
  with the job record.  If the announcement later changes address (SRV
  target switch), polling and cancellation keep going to the *original*
  printer instance -- the one that actually holds the job.

Cancellation before acceptance only reports "cleanup completed" after the
printer confirms the job is gone from its pending queue.  Because the
printer's accept worker and its DELETE handler take the same lock, a
confirmed removal also means the job can never be accepted afterwards.
"""

from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from http import HTTPStatus

from .printer import ACCEPTED, CANCELLED, PENDING, REVOKED, StagingPrinter
from .store import RecordStore, norm

# Manager-side lifecycle (mirrors printer states plus delivery outcomes).
SUBMITTING = "submitting"
DELIVERED = "delivered"          # printer holds the job, waiting/cancelled
AUTO_REVOKING = "auto_revoking"  # accepted; the auto-revoke DELETE is in flight
DONE_REVOKED = "revoked"         # auto-revoked after acceptance
DONE_CANCELLED = "cancelled"     # cancelled before acceptance, queue confirmed
DELIVERY_ERROR = "delivery_error"

# States where nothing more needs to happen for the job.
_TERMINAL = {DONE_REVOKED, DONE_CANCELLED, DELIVERY_ERROR}


class StagingError(Exception):
    """Raised for user-facing staging API mistakes."""


@dataclass
class StagingSubmission:
    job_id: str
    segment: str
    instance: str
    # Pinned at submission time; never re-resolved afterwards.
    endpoint: str
    target_host: str
    target_port: int
    target_ip: str
    document: str
    created_at: float
    state: str = SUBMITTING
    detail: str = ""
    duplicate: bool = False
    printer_state: str | None = None
    revoke_sent: bool = False
    events: list[dict] = field(default_factory=list)

    def add(self, event: str, now: float | None = None, **extra) -> None:
        entry = {"at": time.monotonic() if now is None else now, "event": event}
        entry.update(extra)
        self.events.append(entry)

    def snapshot(self) -> dict:
        return {
            "job_id": self.job_id,
            "segment": self.segment,
            "instance": self.instance,
            "endpoint": self.endpoint,
            "target_host": self.target_host,
            "target_port": self.target_port,
            "target_ip": self.target_ip,
            "document": self.document,
            "state": self.state,
            "detail": self.detail,
            "duplicate": self.duplicate,
            "printer_state": self.printer_state,
            "events": list(self.events),
            "created_at": self.created_at,
        }


def _http_json(
    method: str,
    url: str,
    payload: dict | None = None,
    timeout: float = 3.0,
) -> tuple[int, dict]:
    """One small JSON HTTP call using only the standard library."""
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(body)
        except ValueError:
            return exc.code, {"error": body}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise StagingError(f"HTTP 调用失败 {url}: {exc}") from exc


class StagingManager:
    def __init__(
        self,
        store: RecordStore,
        printers: dict[str, StagingPrinter],
        poll_interval: float = 0.4,
    ) -> None:
        self.store = store
        self.printers = dict(printers)
        self.poll_interval = poll_interval
        self._lock = threading.RLock()
        self._subs: dict[str, StagingSubmission] = {}
        self._stop = threading.Event()
        self._watcher = threading.Thread(
            target=self._watch_loop, name="staging-watcher", daemon=True
        )

    # ------------------------------------------------------------------ #
    def start(self) -> None:
        self._watcher.start()

    def stop(self) -> None:
        self._stop.set()
        if self._watcher.is_alive():
            self._watcher.join(timeout=2)

    # ------------------------------------------------------------------ #
    def _resolve_chain(self, segment: str, instance: str) -> dict:
        chain = self.store.instance_chain(segment, norm(instance))
        if chain is None:
            raise StagingError(
                f"网段 {segment} 上实例 {instance} 的 DNS-SD 记录链不完整"
                "（PTR/SRV/TXT/A 缺项或已过期），暂不投递"
            )
        srv = chain["srv"].rdata
        target = norm(srv["target"])
        ip = chain["a"].rdata
        return {
            "target": target,
            "port": int(srv["port"]),
            "ip": str(ip),
        }

    def current_endpoint(self, segment: str, instance: str) -> dict | None:
        """What a *new* submission would resolve to right now (UI display)."""
        try:
            info = self._resolve_chain(segment, instance)
        except StagingError:
            return None
        info["endpoint"] = f"http://{info['ip']}:{info['port']}"
        return info

    def submit(
        self,
        segment: str,
        instance: str,
        job_id: str,
        document: str,
    ) -> dict:
        """Deliver (or return the existing record for) one numbered job."""
        job_id = str(job_id or "").strip()
        if not job_id:
            raise StagingError("作业编号 job_id 不能为空")
        if segment not in self.printers:
            raise StagingError(f"未知网段 {segment!r}")
        instance = norm(instance)

        with self._lock:
            existing = self._subs.get(job_id)
            if existing is not None:
                # Same number -> exactly one job, no second HTTP delivery.
                snap = existing.snapshot()
                snap["duplicate"] = True
                return snap

        # Resolve through the live record chain while no submission lock is
        # held; the result is pinned onto the record created below.
        info = self._resolve_chain(segment, instance)
        endpoint = f"http://{info['ip']}:{info['port']}"
        now = time.monotonic()
        sub = StagingSubmission(
            job_id=job_id,
            segment=segment,
            instance=instance,
            endpoint=endpoint,
            target_host=info["target"],
            target_port=info["port"],
            target_ip=info["ip"],
            document=document,
            created_at=now,
        )
        sub.add("resolved", now, endpoint=endpoint, target=info["target"])

        with self._lock:
            # Re-check under the lock: a concurrent submit with the same id
            # may have won the race.
            raced = self._subs.get(job_id)
            if raced is not None:
                snap = raced.snapshot()
                snap["duplicate"] = True
                return snap
            self._subs[job_id] = sub

        try:
            sub.add("http_post", url=f"{endpoint}/jobs")
            status, body = _http_json(
                "POST",
                f"{endpoint}/jobs",
                {"id": job_id, "document": document},
            )
        except StagingError as exc:
            with self._lock:
                sub.state = DELIVERY_ERROR
                sub.detail = str(exc)
                sub.add("error", detail=str(exc))
            return sub.snapshot()

        now = time.monotonic()
        with self._lock:
            if status == HTTPStatus.CREATED:
                sub.state = DELIVERED
                sub.duplicate = False
                sub.detail = "样机已接单入队（暂存，不出纸）"
                sub.printer_state = body.get("state", PENDING)
                sub.add("delivered", now, http=status, duplicate=False)
            elif status == HTTPStatus.OK and body.get("duplicate"):
                # Printer remembered the id from a previous process/life;
                # still one single job, surfaced as a retry hit.
                sub.state = DELIVERED
                sub.duplicate = True
                sub.detail = "样机返回同一编号既有作业，未产生第二份"
                sub.printer_state = body.get("state")
                sub.add("delivered", now, http=status, duplicate=True)
            else:
                sub.state = DELIVERY_ERROR
                sub.detail = f"样机拒绝投递 HTTP {status}: {body.get('error')}"
                sub.add("error", now, http=status, detail=body.get("error"))
        return sub.snapshot()

    def cancel(self, job_id: str) -> dict:
        """Cancel before acceptance, or revoke afterwards.

        For the pre-acceptance case the state only becomes ``cancelled``
        once the printer confirms ``removed_from_queue``.  Without that
        confirmation the UI keeps showing "waiting", never a false
        "cleanup completed".
        """
        with self._lock:
            sub = self._subs.get(job_id)
            if sub is None:
                raise StagingError(f"未知作业编号 {job_id!r}")
            if sub.state in _TERMINAL:
                return sub.snapshot()
            sub.add("cancel_requested")

        # Always talk to the pinned endpoint, even if DNS-SD moved.
        status, body = _http_json("DELETE", f"{sub.endpoint}/jobs/{job_id}")
        now = time.monotonic()
        with self._lock:
            if status != HTTPStatus.OK:
                sub.detail = f"取消请求被拒 HTTP {status}: {body.get('error')}"
                sub.add("cancel_failed", now, http=status)
                return sub.snapshot()
            printer_state = body.get("state")
            sub.printer_state = printer_state
            if printer_state == CANCELLED:
                if body.get("removed_from_queue"):
                    sub.state = DONE_CANCELLED
                    sub.detail = "清理完成：样机确认该作业已不在队列中，此后也不会受理"
                    sub.add("cleanup_confirmed", now)
                else:
                    # Explicitly do NOT claim completion without confirmation.
                    sub.state = DELIVERED
                    sub.detail = "样机尚未确认队列清理，继续等待确认"
                    sub.add("cleanup_unconfirmed", now)
            elif printer_state == REVOKED:
                sub.state = DONE_REVOKED
                sub.detail = "受理后撤销（自动撤销外的手动路径），未出纸"
                sub.add("revoked", now)
            else:
                sub.detail = f"样机返回意外状态 {printer_state!r}"
                sub.add("cancel_unexpected", now, printer_state=printer_state)
            return sub.snapshot()

    # ------------------------------------------------------------------ #
    def _watch_loop(self) -> None:
        """Poll held jobs: auto-revoke on accept, mirror printer state."""
        while not self._stop.wait(self.poll_interval):
            try:
                self.poll_once()
            except Exception:
                # A watcher must never die on a transient HTTP error.
                pass

    def poll_once(self) -> None:
        with self._lock:
            active = [
                sub for sub in self._subs.values()
                if sub.state not in _TERMINAL
            ]
        for sub in active:
            self._poll_one(sub)

    def _poll_one(self, sub: StagingSubmission) -> None:
        try:
            status, body = _http_json(
                "GET", f"{sub.endpoint}/jobs/{sub.job_id}", timeout=2.0
            )
        except StagingError as exc:
            with self._lock:
                sub.add("poll_error", detail=str(exc))
            return
        if status != HTTPStatus.OK:
            with self._lock:
                sub.add("poll_error", http=status, detail=body.get("error"))
            return
        printer_state = body.get("state")
        now = time.monotonic()
        with self._lock:
            sub.printer_state = printer_state
            if printer_state == PENDING:
                if sub.state != DELIVERED:
                    sub.state = DELIVERED
                return
            if printer_state == ACCEPTED:
                if sub.state in (SUBMITTING, DELIVERED):
                    sub.state = AUTO_REVOKING
                    sub.detail = "样机已受理，正在自动撤销…"
                    sub.add("accepted", now)
                # If the revoke was already sent, just wait for its result.
                if sub.revoke_sent:
                    return
            elif printer_state == REVOKED:
                sub.state = DONE_REVOKED
                sub.detail = "受理后已自动撤销，未出纸"
                sub.add("auto_revoked", now)
                return
            elif printer_state == CANCELLED:
                # The printer may have processed a DELETE between our
                # polls; treat confirmed removal as the terminal state.
                if body.get("removed_from_queue", True):
                    sub.state = DONE_CANCELLED
                    sub.detail = "清理完成：样机确认该作业已不在队列中"
                    sub.add("cleanup_confirmed", now)
                return
            else:
                return

        # State was AUTO_REVOKING -> send the revoke to the pinned endpoint.
        with self._lock:
            if sub.revoke_sent:
                return
            sub.revoke_sent = True
        try:
            rstatus, rbody = _http_json(
                "DELETE", f"{sub.endpoint}/jobs/{sub.job_id}"
            )
        except StagingError as exc:
            with self._lock:
                sub.revoke_sent = False  # allow the next poll to retry
                sub.add("revoke_error", detail=str(exc))
            return
        now = time.monotonic()
        with self._lock:
            if rstatus == HTTPStatus.OK and rbody.get("state") == REVOKED:
                sub.state = DONE_REVOKED
                sub.printer_state = REVOKED
                sub.detail = "受理后已自动撤销，未出纸"
                sub.add("auto_revoked", now, http=rstatus)
            else:
                sub.add("revoke_failed", now, http=rstatus,
                        detail=rbody.get("error"))

    # ------------------------------------------------------------------ #
    def set_accept_delay(self, segment: str, seconds: float) -> None:
        printer = self.printers.get(segment)
        if printer is None:
            raise StagingError(f"未知网段 {segment!r}")
        printer.set_accept_delay(seconds)

    def reset(self) -> None:
        with self._lock:
            self._subs.clear()
        for printer in self.printers.values():
            printer.reset()

    def snapshot(self) -> dict:
        now = time.monotonic()
        with self._lock:
            subs = [sub.snapshot() for sub in self._subs.values()]
        printers = {
            seg: printer.queue_snapshot() for seg, printer in self.printers.items()
        }
        # Show, per live instance, where a brand-new submission would go and
        # how that differs from the endpoint pinned to existing jobs.
        current: dict[str, dict] = {}
        for seg, printer in self.printers.items():
            for instance in self.store.ready_instances(seg):
                info = self.current_endpoint(seg, instance)
                if info is not None:
                    current[f"{seg}/{instance}"] = info
        return {"now": now, "submissions": subs, "printers": printers,
                "current_endpoints": current}
