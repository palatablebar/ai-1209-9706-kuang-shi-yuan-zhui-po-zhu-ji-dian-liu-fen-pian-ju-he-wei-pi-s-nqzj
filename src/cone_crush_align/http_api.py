from __future__ import annotations

import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .coordinator import CrusherPipelineCoordinator

ROUTES_MANIFEST = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active policy state summary"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API routes"},
    {"method": "GET", "path": "/api/v1/crusher/state", "summary": "Active policy, scale lock, and frozen batch state"},
    {"method": "POST", "path": "/api/v1/crusher/batches", "summary": "Ingest, align, gate, and commit a crusher micro-batch (window_id routes to continuation segments)"},
    {"method": "POST", "path": "/api/v1/crusher/policies/rollback", "summary": "Rollback policy checkpoint and freeze stale/retracted batches and windows"},
    {"method": "GET", "path": "/api/v1/crusher/audit", "summary": "Recent commit ledger, frozen batches, and audit events"},
    {"method": "GET", "path": "/api/v1/crusher/windows", "summary": "List report windows and status counts"},
    {"method": "POST", "path": "/api/v1/crusher/windows", "summary": "Open a continuation report window pinned to the active policy snapshot"},
    {"method": "GET", "path": "/api/v1/crusher/windows/{window_id}", "summary": "Window snapshot with segments, publications, events, and settlement reconciliation"},
    {"method": "POST", "path": "/api/v1/crusher/windows/{window_id}/segments", "summary": "Submit one continuation segment (out-of-order, retry, or reconnect backfill)"},
    {"method": "POST", "path": "/api/v1/crusher/windows/{window_id}/evaluate", "summary": "Compute the system publication decision for the current partial window"},
    {"method": "POST", "path": "/api/v1/crusher/windows/{window_id}/settle", "summary": "Assemble the window, reconcile segmented vs whole-window parameters, publish, and commit"},
]

WINDOW_PATH_RE = re.compile(r"^/api/v1/crusher/windows/(?P<window_id>[^/]+)(?:/(?P<action>segments|evaluate|settle))?$")


def _decode_json_body(body_bytes: bytes) -> tuple[dict[str, Any] | None, tuple[int, dict[str, Any]] | None]:
    if not body_bytes:
        return {}, None
    try:
        decoded = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, (400, {"error": "invalid_json", "message": str(exc)})
    if not isinstance(decoded, dict):
        return None, (400, {"error": "invalid_json", "message": "request body must be a JSON object"})
    return decoded, None


class CrusherApiRouter:
    """Stateless HTTP route dispatcher delegating to CrusherPipelineCoordinator."""

    def __init__(self, coordinator: CrusherPipelineCoordinator) -> None:
        self.coordinator = coordinator

    def dispatch(self, method: str, target: str, body_bytes: bytes = b"") -> tuple[int, dict[str, Any]]:
        parsed = urlparse(target)
        path = parsed.path
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        if upper_method == "GET" and path == "/healthz":
            state = self.coordinator.repo.get_policy_state()
            return 200, {
                "status": "ok",
                "service": "cone_crush_align",
                "policy_version": state.policy_version,
                "scale_version": state.scale_version,
                "revision": state.revision,
            }

        if upper_method == "GET" and path == "/routes":
            return 200, {"routes": ROUTES_MANIFEST}

        if upper_method == "GET" and path == "/api/v1/crusher/state":
            return 200, self.coordinator.get_state()

        if upper_method == "GET" and path == "/api/v1/crusher/audit":
            raw_limit = query.get("limit", ["50"])[0]
            try:
                limit = max(1, min(500, int(raw_limit)))
            except ValueError:
                return 400, {"error": "validation_error", "message": "limit must be an integer"}
            return 200, self.coordinator.get_audit(limit=limit)

        if upper_method == "GET" and path == "/api/v1/crusher/windows":
            return self.coordinator.list_report_windows(query.get("limit", ["50"])[0])

        if upper_method == "POST" and path == "/api/v1/crusher/windows":
            payload, error = _decode_json_body(body_bytes)
            if error is not None:
                return error
            return self.coordinator.open_report_window(payload or {})

        window_match = WINDOW_PATH_RE.match(path)
        if window_match is not None:
            window_id = unquote(window_match.group("window_id"))
            action = window_match.group("action")
            if upper_method == "GET" and action is None:
                return self.coordinator.get_report_window(window_id)
            if upper_method == "POST":
                payload, error = _decode_json_body(body_bytes)
                if error is not None:
                    return error
                payload = payload or {}
                if action == "segments":
                    return self.coordinator.submit_window_segment(payload, window_id=window_id)
                if action == "evaluate":
                    return self.coordinator.evaluate_report_window(window_id)
                if action == "settle":
                    return self.coordinator.settle_report_window(window_id, payload)
            return 404, {"error": "not_found", "method": upper_method, "path": path}

        if upper_method == "POST" and path in {
            "/api/v1/crusher/batches",
            "/api/v1/crusher/policies/rollback",
        }:
            payload, error = _decode_json_body(body_bytes)
            if error is not None:
                return error
            payload = payload or {}
            if path == "/api/v1/crusher/batches":
                return self.coordinator.submit_batch(payload)
            return self.coordinator.rollback_policy(payload)

        return 404, {"error": "not_found", "method": upper_method, "path": path}


def make_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    coordinator: CrusherPipelineCoordinator | None = None,
    db_path: str | None = None,
) -> tuple[ThreadingHTTPServer, CrusherPipelineCoordinator]:
    """Instantiate a ThreadingHTTPServer bound to CrusherApiRouter."""
    coord = coordinator or CrusherPipelineCoordinator(db_path=db_path)
    router = CrusherApiRouter(coord)

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            code, payload = router.dispatch("GET", self.path)
            self._send_json(code, payload)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            code, payload = router.dispatch("POST", self.path, body)
            self._send_json(code, payload)

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer((host, port), _Handler)
    return server, coord
