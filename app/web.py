"""Flask control panel for the IPP discovery gateway.

The page drives two simulated printers (one per segment).  Every button
sends real UDP datagrams to the segment's announcement socket or real
DNS queries to the gateway, so the displayed answers are genuine
on-the-wire replies, not in-process function calls.
"""

from __future__ import annotations

import socket

from dnslib import DNSRecord, QTYPE, RCODE
from flask import Flask, jsonify, render_template, request

from .announcer import AnnouncerListener
from .staging import StagingError, StagingManager
from .store import RecordStore

_ALLOWED_RTYPES = {"PTR", "SRV", "TXT", "A"}
_ALLOWED_QTYPES = {"PTR", "SRV", "TXT", "A", "AAAA", "ANY"}


def create_app(
    store: RecordStore,
    listeners: dict[str, AnnouncerListener],
    dns_host: str,
    dns_port: int,
    staging: StagingManager | None = None,
) -> Flask:
    app = Flask(__name__)
    app.config["STORE"] = store
    app.config["LISTENERS"] = listeners
    app.config["DNS_HOST"] = dns_host
    app.config["DNS_PORT"] = dns_port
    app.config["STAGING"] = staging

    def _listener(segment: str) -> AnnouncerListener:
        if segment not in listeners:
            raise KeyError(f"unknown segment {segment!r}")
        return listeners[segment]

    @app.get("/")
    def index() -> str:
        printer_meta = {}
        if staging is not None:
            for seg, printer in staging.printers.items():
                printer_meta[seg] = {
                    "host": printer.host,
                    "port": printer.port,
                    "accept_delay": printer.queue_snapshot()["accept_delay"],
                }
        return render_template(
            "index.html",
            segments=list(listeners),
            dns_host=dns_host,
            dns_port=dns_port,
            printers=printer_meta,
        )

    @app.get("/api/state")
    def get_state():
        stats = {}
        for seg, listener in listeners.items():
            with listener.stats_lock:
                stats[seg] = {
                    "bind": f"{listener.host}:{listener.port}",
                    "packets_received": listener.packets_received,
                    "records_received": listener.records_received,
                    "parse_errors": listener.parse_errors,
                    "last_error": listener.last_error,
                }
        return jsonify({"store": store.snapshot(), "listeners": stats})

    @app.post("/api/announce")
    def announce():
        """Forward one announcement datagram to a segment socket."""
        payload = request.get_json(force=True, silent=False)
        segment = payload.get("segment")
        records = payload.get("records")
        if not isinstance(records, list) or not records:
            return jsonify({"error": "records must be a non-empty list"}), 400
        try:
            listener = _listener(segment)
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 400
        for rec in records:
            if rec.get("rtype", "").upper() not in _ALLOWED_RTYPES:
                return jsonify({"error": f"bad rtype in {rec!r}"}), 400
            rec["rtype"] = rec["rtype"].upper()
        try:
            size = listener.send_packet(records)
        except (ValueError, KeyError, TypeError) as exc:
            return jsonify({"error": f"malformed record: {exc}"}), 400
        return jsonify({"ok": True, "segment": segment, "bytes_sent": size})

    @app.post("/api/query")
    def query():
        """Send a real UDP DNS query and return the decoded reply."""
        payload = request.get_json(force=True, silent=False)
        qname = (payload.get("qname") or "").strip()
        qtype = (payload.get("qtype") or "").strip().upper()
        if not qname:
            return jsonify({"error": "qname required"}), 400
        if qtype not in _ALLOWED_QTYPES:
            return jsonify({"error": f"qtype must be one of {sorted(_ALLOWED_QTYPES)}"}), 400
        try:
            question = DNSRecord.question(qname, qtype)
            data = question.pack()
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.settimeout(3)
            sock.sendto(data, (dns_host, dns_port))
            raw, _ = sock.recvfrom(65535)
            sock.close()
            reply = DNSRecord.parse(raw)
        except socket.timeout:
            return jsonify({"error": "query timed out"}), 504
        except Exception as exc:  # malformed qname etc.
            return jsonify({"error": str(exc)}), 400

        answers = []
        for rr in reply.rr:
            answers.append(_decode_answer(rr))
        return jsonify({
            "qname": qname,
            "qtype": qtype,
            "rcode": RCODE[reply.header.rcode],
            "id": reply.header.id,
            "answer_count": len(reply.rr),
            "answers": answers,
            "raw_hex": raw.hex(),
        })

    @app.post("/api/reset")
    def reset():
        store.clear()
        for listener in listeners.values():
            with listener.stats_lock:
                listener.packets_received = 0
                listener.records_received = 0
                listener.parse_errors = 0
                listener.last_error = None
        if staging is not None:
            staging.reset()
        return jsonify({"ok": True})

    # ------------------------------------------------------------------ #
    # Staging trial submission (paperless queue acceptance test)
    # ------------------------------------------------------------------ #
    @app.post("/api/staging/announce-local")
    def staging_announce_local():
        """Announce one segment's chain pointing at its local staging printer.

        The four DNS-SD records are sent as four independent UDP datagrams
        (the same path the per-record buttons use), with the A record
        resolving to the loopback address that hosts the staging HTTP
        service and the SRV port set to that printer's real port.
        """
        payload = request.get_json(force=True, silent=False)
        segment = payload.get("segment")
        try:
            listener = _listener(segment)
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 400
        if staging is None or segment not in staging.printers:
            return jsonify({"error": "staging printer not available"}), 400
        printer = staging.printers[segment]
        instance = (payload.get("instance") or "").strip()
        host = (payload.get("host") or "").strip()
        ttl = int(payload.get("ttl") or 120)
        txt = payload.get("txt") or [
            "txtvers=1",
            "rp=ipp/print",
            f"ty=Staging trial printer ({segment})",
            "pdl=application/pdf",
            "staging=1",
        ]
        if not instance or not host:
            return jsonify({"error": "instance and host required"}), 400
        if not isinstance(txt, list) or not all(isinstance(c, str) for c in txt):
            return jsonify({"error": "txt must be a list of strings"}), 400
        records = [
            [{"rtype": "PTR", "name": "_ipp._tcp.local", "ttl": ttl,
              "target": instance}],
            [{"rtype": "SRV", "name": instance, "ttl": ttl,
              "srv": {"priority": 0, "weight": 0, "port": printer.port,
                      "target": host}}],
            [{"rtype": "TXT", "name": instance, "ttl": ttl, "txt": txt}],
            [{"rtype": "A", "name": host, "ttl": ttl, "ip": printer.host}],
        ]
        total = 0
        for packet in records:
            total += listener.send_packet(packet)
        return jsonify({
            "ok": True,
            "segment": segment,
            "endpoint": f"http://{printer.host}:{printer.port}",
            "bytes_sent": total,
            "packets": len(records),
        })

    @app.get("/api/staging/state")
    def staging_state():
        if staging is None:
            return jsonify({"error": "staging disabled"}), 404
        return jsonify(staging.snapshot())

    @app.post("/api/staging/jobs")
    def staging_submit():
        if staging is None:
            return jsonify({"error": "staging disabled"}), 404
        payload = request.get_json(force=True, silent=False)
        segment = payload.get("segment")
        instance = (payload.get("instance") or "").strip()
        job_id = str(payload.get("job_id") or "").strip()
        document = str(payload.get("document") or "staging trial job")
        if not segment or not instance or not job_id:
            return jsonify({"error": "segment, instance and job_id required"}), 400
        try:
            return jsonify(staging.submit(segment, instance, job_id, document))
        except StagingError as exc:
            status = 409 if "记录链不完整" in str(exc) else 400
            return jsonify({"error": str(exc)}), status

    @app.post("/api/staging/jobs/<job_id>/cancel")
    def staging_cancel(job_id: str):
        if staging is None:
            return jsonify({"error": "staging disabled"}), 404
        try:
            return jsonify(staging.cancel(job_id))
        except StagingError as exc:
            return jsonify({"error": str(exc)}), 404

    @app.post("/api/staging/config")
    def staging_config():
        if staging is None:
            return jsonify({"error": "staging disabled"}), 404
        payload = request.get_json(force=True, silent=False)
        segment = payload.get("segment")
        try:
            delay = float(payload.get("accept_delay"))
        except (TypeError, ValueError):
            return jsonify({"error": "accept_delay must be a number"}), 400
        if delay < 0:
            return jsonify({"error": "accept_delay must be >= 0"}), 400
        try:
            staging.set_accept_delay(segment, delay)
        except StagingError as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify(staging.printers[segment].queue_snapshot())

    return app


def _decode_answer(rr) -> dict:
    rtype = QTYPE[rr.rtype]
    base = {
        "name": str(rr.rname),
        "rtype": rtype,
        "ttl": int(rr.ttl),
    }
    if rtype == "PTR":
        base["rdata"] = str(rr.rdata.label)
    elif rtype == "SRV":
        base["rdata"] = {
            "priority": int(rr.rdata.priority),
            "weight": int(rr.rdata.weight),
            "port": int(rr.rdata.port),
            "target": str(rr.rdata.target),
        }
    elif rtype == "TXT":
        base["rdata"] = [
            chunk.decode("utf-8", "replace") for chunk in rr.rdata.data
        ]
    elif rtype == "A":
        base["rdata"] = str(rr.rdata)
    else:
        base["rdata"] = str(rr.rdata)
    return base
