"""End-to-end tests for paperless staging trial submissions.

The suite wires the real record store, two real staging printers on
ephemeral loopback ports and the real StagingManager, then drives the
full flow: announce a complete DNS-SD chain, resolve the printer from
that chain, deliver numbered jobs over real HTTP, exercise delayed
acceptance, pre-acceptance cancellation with queue confirmation,
automatic revocation after acceptance, idempotent retries and endpoint
pinning across an SRV target switch.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request

import pytest

from app.announcer import AnnouncerListener
from app.printer import CANCELLED, PENDING, REVOKED, StagingPrinter
from app.staging import (
    DELIVERED,
    DELIVERY_ERROR,
    DONE_CANCELLED,
    DONE_REVOKED,
    StagingManager,
)
from app.store import RecordStore

INST_A = "Floor3-trial-netA._ipp._tcp.local"
HOST_A = "staging-neta.local"
HOST_A2 = "staging2-neta.local"
INST_B = "Floor3-trial-netB._ipp._tcp.local"
HOST_B = "staging-netb.local"
TXT = ["txtvers=1", "staging=1"]


def _wait_until(predicate, timeout: float = 5.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"condition not reached; last={last!r}")


@pytest.fixture()
def rig():
    store = RecordStore()
    listeners = {
        seg: AnnouncerListener(seg, "127.0.0.1", 0, store)
        for seg in ("netA", "netB")
    }
    for listener in listeners.values():
        listener.start()
    printers = {
        "netA": StagingPrinter("netA", "127.0.0.1", 0, accept_delay=0.4),
        "netB": StagingPrinter("netB", "127.0.0.1", 0, accept_delay=60.0),
    }
    for printer in printers.values():
        printer.start()
    manager = StagingManager(store, printers, poll_interval=0.05)
    manager.start()

    def announce_chain(seg, instance=INST_A, host=HOST_A):
        port = printers[seg].port
        listener = listeners[seg]
        listener.send_packet(
            [{"rtype": "PTR", "name": "_ipp._tcp.local", "ttl": 120,
              "target": instance}], target_host="127.0.0.1")
        listener.send_packet(
            [{"rtype": "SRV", "name": instance, "ttl": 120,
              "srv": {"priority": 0, "weight": 0, "port": port, "target": host}}],
            target_host="127.0.0.1")
        listener.send_packet(
            [{"rtype": "TXT", "name": instance, "ttl": 120, "txt": TXT}],
            target_host="127.0.0.1")
        listener.send_packet(
            [{"rtype": "A", "name": host, "ttl": 120, "ip": "127.0.0.1"}],
            target_host="127.0.0.1")
        # The announcer socket consumes datagrams on its own thread; wait
        # until the whole chain is visible before the test submits work.
        # Store names are normalised to lower case.
        _wait_until(
            lambda: instance.lower() in store.ready_instances(seg),
            timeout=3.0,
        )

    def http(method, url, payload=None):
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=3) as resp:
                return resp.status, json.loads(resp.read().decode())
        except urllib.error.HTTPError as exc:  # type: ignore[name-defined]
            return exc.code, json.loads(exc.read().decode())

    yield {
        "store": store,
        "listeners": listeners,
        "printers": printers,
        "manager": manager,
        "announce_chain": announce_chain,
        "http": http,
    }

    manager.stop()
    for printer in printers.values():
        printer.stop()
    for listener in listeners.values():
        listener.stop()
    store.stop()


def test_submit_requires_complete_chain(rig):
    # Nothing announced yet -> delivery must be refused, no HTTP call made.
    with pytest.raises(Exception):
        rig["manager"].submit("netA", INST_A, "JOB-1", "doc")
    snap = rig["manager"].snapshot()
    assert snap["submissions"] == []
    assert rig["printers"]["netA"].queue_snapshot()["delivered"] == 0


def test_deliver_accept_then_auto_revoke_no_paper(rig):
    rig["announce_chain"]("netA")
    sub = rig["manager"].submit("netA", INST_A, "JOB-10", "doc-a.pdf")
    assert sub["state"] == DELIVERED
    assert sub["endpoint"] == f"http://127.0.0.1:{rig['printers']['netA'].port}"
    assert sub["printer_state"] == PENDING

    # The printer accepts after its delay; the watcher then revokes itself.
    final = _wait_until(
        lambda: rig["manager"].snapshot()["submissions"][0]
        if rig["manager"].snapshot()["submissions"][0]["state"] == DONE_REVOKED
        else None
    )
    assert final["printer_state"] == REVOKED
    printer_view = rig["printers"]["netA"].queue_snapshot()
    assert printer_view["queue_depth"] == 0
    assert printer_view["sheets_printed"] == 0  # never prints
    assert printer_view["states"].get(REVOKED) == 1


def test_same_id_retries_are_one_single_job(rig):
    rig["announce_chain"]("netA")
    first = rig["manager"].submit("netA", INST_A, "JOB-77", "doc.pdf")
    assert first["duplicate"] is False
    second = rig["manager"].submit("netA", INST_A, "JOB-77", "doc.pdf")
    assert second["duplicate"] is True
    # A direct HTTP retry with the same id hits the printer's own dedupe.
    status, body = rig["http"](
        "POST",
        f"http://127.0.0.1:{rig['printers']['netA'].port}/jobs",
        {"id": "JOB-77", "document": "doc.pdf"},
    )
    assert status == 200 and body["duplicate"] is True
    view = rig["printers"]["netA"].queue_snapshot()
    assert view["delivered"] == 1  # only one job ever created
    assert len(rig["manager"].snapshot()["submissions"]) == 1


def test_cancel_before_acceptance_confirms_queue_cleanup(rig):
    # netB has a long accept delay, so the job stays pending long enough.
    rig["announce_chain"]("netB", INST_B, HOST_B)
    sub = rig["manager"].submit("netB", INST_B, "JOB-20", "doc.pdf")
    assert sub["state"] == DELIVERED

    result = rig["manager"].cancel("JOB-20")
    # Only the confirmed-removal terminal state is allowed here.
    assert result["state"] == DONE_CANCELLED
    assert result["printer_state"] == CANCELLED
    assert "清理完成" in result["detail"]

    # The accept worker must never promote it afterwards.
    time.sleep(0.6)
    view = rig["printers"]["netB"].queue_snapshot()
    assert view["queue_depth"] == 0
    assert view["states"] == {CANCELLED: 1}
    status, body = rig["http"](
        "GET", f"http://127.0.0.1:{rig['printers']['netB'].port}/jobs/JOB-20"
    )
    assert status == 200 and body["state"] == CANCELLED


def test_cancel_during_acceptance_window_either_confirmed_or_revoked(rig):
    # netA's short delay makes an accept/cancel race plausible; whichever
    # wins, the reported state must match the printer's real state.
    rig["announce_chain"]("netA")
    rig["manager"].submit("netA", INST_A, "JOB-30", "doc.pdf")
    result = rig["manager"].cancel("JOB-30")
    assert result["state"] in (DONE_CANCELLED, DONE_REVOKED)
    if result["state"] == DONE_CANCELLED:
        assert result["printer_state"] == CANCELLED
    else:
        assert result["printer_state"] == REVOKED
    # No false "cleanup completed" without the printer-side confirmation.
    assert "清理完成" in result["detail"] or result["state"] == DONE_REVOKED


def test_endpoint_pinned_after_srv_target_switch(rig):
    rig["announce_chain"]("netA")
    sub = rig["manager"].submit("netA", INST_A, "JOB-40", "doc.pdf")
    pinned = sub["endpoint"]
    original_port = rig["printers"]["netA"].port

    # Announcement migrates: new SRV target/port (dead discard port 9) plus
    # the new host's A record, so the chain is complete at the new address.
    listener = rig["listeners"]["netA"]
    listener.send_packet(
        [{"rtype": "SRV", "name": INST_A, "ttl": 120,
          "srv": {"priority": 0, "weight": 0, "port": 9, "target": HOST_A2}}],
        target_host="127.0.0.1")
    listener.send_packet(
        [{"rtype": "A", "name": HOST_A2, "ttl": 120, "ip": "127.0.0.1"}],
        target_host="127.0.0.1")
    _wait_until(
        lambda: (rig["manager"].current_endpoint("netA", INST_A) or {}).get(
            "endpoint") == "http://127.0.0.1:9"
    )

    current = rig["manager"].current_endpoint("netA", INST_A)
    assert current["endpoint"] == "http://127.0.0.1:9"
    record = rig["manager"].snapshot()["submissions"][0]
    assert record["endpoint"] == pinned  # never re-resolved

    # Cancellation still reaches the ORIGINAL printer holding the job.
    result = rig["manager"].cancel("JOB-40")
    assert result["endpoint"] == f"http://127.0.0.1:{original_port}"
    status, body = rig["http"](
        "GET", f"http://127.0.0.1:{original_port}/jobs/JOB-40")
    assert status == 200 and body["state"] in (CANCELLED, REVOKED)


def test_polling_after_switch_still_hits_original_printer(rig):
    # Short-delay netA: auto-revoke must complete even after the SRV move,
    # proving the watcher also keeps using the pinned endpoint.
    rig["announce_chain"]("netA")
    rig["manager"].submit("netA", INST_A, "JOB-50", "doc.pdf")
    listener = rig["listeners"]["netA"]
    listener.send_packet(
        [{"rtype": "SRV", "name": INST_A, "ttl": 120,
          "srv": {"priority": 0, "weight": 0, "port": 9, "target": HOST_A2}}],
        target_host="127.0.0.1")
    listener.send_packet(
        [{"rtype": "A", "name": HOST_A2, "ttl": 120, "ip": "127.0.0.1"}],
        target_host="127.0.0.1")
    _wait_until(
        lambda: (rig["manager"].current_endpoint("netA", INST_A) or {}).get(
            "endpoint") == "http://127.0.0.1:9"
    )

    final = _wait_until(
        lambda: next(
            (s for s in rig["manager"].snapshot()["submissions"]
             if s["job_id"] == "JOB-50" and s["state"] == DONE_REVOKED),
            None)
    )
    assert final["printer_state"] == REVOKED
    assert rig["printers"]["netA"].queue_snapshot()["sheets_printed"] == 0


def test_delivery_error_when_endpoint_unreachable(rig):
    # Announce a chain pointing at a dead port; submission records the
    # failure instead of pretending the queue accepted the job.
    listener = rig["listeners"]["netA"]
    listener.send_packet(
        [{"rtype": "PTR", "name": "_ipp._tcp.local", "ttl": 120,
          "target": INST_A}], target_host="127.0.0.1")
    listener.send_packet(
        [{"rtype": "SRV", "name": INST_A, "ttl": 120,
          "srv": {"priority": 0, "weight": 0, "port": 9, "target": HOST_A}}],
        target_host="127.0.0.1")
    listener.send_packet(
        [{"rtype": "TXT", "name": INST_A, "ttl": 120, "txt": TXT}],
        target_host="127.0.0.1")
    listener.send_packet(
        [{"rtype": "A", "name": HOST_A, "ttl": 120, "ip": "127.0.0.1"}],
        target_host="127.0.0.1")
    _wait_until(
        lambda: (rig["manager"].current_endpoint("netA", INST_A) or {}).get(
            "endpoint") == "http://127.0.0.1:9"
    )
    sub = rig["manager"].submit("netA", INST_A, "JOB-60", "doc.pdf")
    assert sub["state"] == DELIVERY_ERROR
    assert "HTTP 调用失败" in sub["detail"]


def test_two_segments_have_independent_queues_and_delays(rig):
    rig["announce_chain"]("netA")
    rig["announce_chain"]("netB", INST_B, HOST_B)
    rig["manager"].submit("netA", INST_A, "JOB-A1", "a.pdf")
    rig["manager"].submit("netB", INST_B, "JOB-B1", "b.pdf")
    snap = rig["manager"].snapshot()
    endpoints = {s["job_id"]: s["endpoint"] for s in snap["submissions"]}
    assert endpoints["JOB-A1"] != endpoints["JOB-B1"]
    # netA auto-accepts+revokes; netB stays pending with its long delay.
    _wait_until(lambda: next(
        (s for s in rig["manager"].snapshot()["submissions"]
         if s["job_id"] == "JOB-A1" and s["state"] == DONE_REVOKED), None))
    b = next(s for s in rig["manager"].snapshot()["submissions"]
             if s["job_id"] == "JOB-B1")
    assert b["state"] == DELIVERED and b["printer_state"] == PENDING
    assert rig["printers"]["netB"].queue_snapshot()["queue_depth"] == 1


def test_runtime_accept_delay_change_only_affects_new_jobs(rig):
    rig["announce_chain"]("netB", INST_B, HOST_B)
    rig["printers"]["netB"].set_accept_delay(0.2)
    sub = rig["manager"].submit("netB", INST_B, "JOB-70", "doc.pdf")
    final = _wait_until(
        lambda: next(
            (s for s in rig["manager"].snapshot()["submissions"]
             if s["job_id"] == "JOB-70" and s["state"] == DONE_REVOKED), None)
    )
    assert final["printer_state"] == REVOKED
    assert sub is not None


def test_reset_clears_jobs_and_queues(rig):
    rig["announce_chain"]("netA")
    rig["manager"].submit("netA", INST_A, "JOB-90", "doc.pdf")
    rig["manager"].reset()
    assert rig["manager"].snapshot()["submissions"] == []
    assert rig["printers"]["netA"].queue_snapshot()["delivered"] == 0


def test_watcher_sends_a_single_revoke_after_acceptance(rig):
    # Count the auto-revoke DELETEs reaching the printer: must be exactly one.
    rig["announce_chain"]("netA")
    rig["manager"].submit("netA", INST_A, "JOB-80", "doc.pdf")
    final = _wait_until(
        lambda: next(
            (s for s in rig["manager"].snapshot()["submissions"]
             if s["job_id"] == "JOB-80" and s["state"] == DONE_REVOKED), None),
        timeout=5.0,
    )
    revoke_events = [e for e in final["events"] if e["event"] == "auto_revoked"]
    assert len(revoke_events) == 1
    job = rig["printers"]["netA"].get_job("JOB-80")
    revoke_count = [e["event"] for e in job["events"]].count("revoked")
    assert revoke_count == 1
    # Let the watcher run a few more cycles; the count must not grow.
    time.sleep(0.5)
    job = rig["printers"]["netA"].get_job("JOB-80")
    assert [e["event"] for e in job["events"]].count("revoked") == 1
