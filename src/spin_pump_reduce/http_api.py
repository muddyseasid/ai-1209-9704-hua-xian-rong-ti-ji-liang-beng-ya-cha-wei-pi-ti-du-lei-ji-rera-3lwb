"""Standard-library ThreadingHTTPServer API for spin manifold batch reduction and policy control."""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from spin_pump_reduce.melt_scale_guard.contracts import RuleVersionMismatchError
from spin_pump_reduce.pack_clog_gate.contracts import ClogGateVersionError
from spin_pump_reduce.pump_decimal_agg.contracts import ReductionVersionConflictError
from spin_pump_reduce.pump_reconcile_log.contracts import ReconciliationMismatchError
from spin_pump_reduce.pump_reconcile_log.service import PumpReconcileService
from spin_pump_reduce.segment_replay.contracts import (
    SegmentConflictError,
    SegmentIncompleteError,
    SegmentReplayError,
    SegmentSessionNotFoundError,
    SegmentVersionVoidedError,
)
from spin_pump_reduce.spin_version_store.contracts import (
    IdempotencyConflictError,
    OptimisticLockError,
    StaleBatchFrozenError,
    VersionNotFoundError,
)
from spin_pump_reduce.spin_version_store.service import SpinVersionStore
from spin_pump_reduce.spinneret_intake.contracts import IntakeValidationError

REGISTERED_ROUTES = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active rule version check"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "GET", "path": "/api/v1/spin/state", "summary": "Current policy rule, weights, and checkpoint summary"},
    {"method": "POST", "path": "/api/v1/spin/batches", "summary": "Ingest, reduce, accumulate, and arbitrate a pump batch"},
    {"method": "POST", "path": "/api/v1/spin/policies/rollback", "summary": "Rollback active rule version and freeze stale batches"},
    {"method": "GET", "path": "/api/v1/spin/audit", "summary": "Fetch recent audit journal events and checkpoints"},
    {"method": "POST", "path": "/api/v1/spin/box-sessions", "summary": "Open a segmented whole-box retransmission continuation session"},
    {"method": "GET", "path": "/api/v1/spin/box-sessions", "summary": "List segmented box sessions"},
    {"method": "GET", "path": "/api/v1/spin/box-sessions/{session_id}", "summary": "Fetch segmented session coverage and status"},
    {"method": "POST", "path": "/api/v1/spin/box-sessions/{session_id}/segments", "summary": "Submit one fault-prone segment (order/retransmit/empty/ahead safe)"},
    {"method": "POST", "path": "/api/v1/spin/box-sessions/{session_id}/watermark", "summary": "Advance the ingestion watermark and release ahead readings"},
    {"method": "POST", "path": "/api/v1/spin/box-sessions/{session_id}/evaluate-alert", "summary": "Decide whether to publish the filter-change alert under current coverage"},
    {"method": "POST", "path": "/api/v1/spin/box-sessions/{session_id}/complete", "summary": "Settle the segmented box through the whole-box direct path"},
    {"method": "GET", "path": "/api/v1/spin/box-sessions/{session_id}/alerts", "summary": "List alerts emitted by the publication timing policy"},
)

_SESSION_PREFIX = "/api/v1/spin/box-sessions"


def default_db_path() -> str:
    env_path = os.environ.get("SPIN_PUMP_DB_PATH")
    if env_path:
        return env_path
    if Path("/data").is_dir():
        return "/data/spin_pump.db"
    return "spin_pump.db"


class SpinHttpApp:
    """Testable route dispatcher wrapping PumpReconcileService and SpinVersionStore."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._store = SpinVersionStore(db_path=db_path)
        self._reconcile = PumpReconcileService(self._store)

    @property
    def store(self) -> SpinVersionStore:
        return self._store

    @property
    def reconcile(self) -> PumpReconcileService:
        return self._reconcile

    @property
    def segments(self):
        """Single segmented-session coordinator bound to this app's reconcile service."""
        return self._reconcile.segment_coordinator()

    def close(self) -> None:
        self._store.close()

    @staticmethod
    def _parse_json_body(body_bytes: bytes) -> dict[str, Any]:
        if not body_bytes.strip():
            return {}
        try:
            payload = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IntakeValidationError(f"invalid JSON payload: {exc}") from exc
        if not isinstance(payload, dict):
            raise IntakeValidationError("JSON body must be an object")
        return payload

    def dispatch(self, method: str, raw_path: str, body_bytes: bytes = b"") -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path
        upper_method = method.upper()

        if upper_method == "GET" and path == "/healthz":
            rule = self._store.get_active_rule()
            return 200, {
                "status": "ok",
                "service": "spin_pump_reduce",
                "active_rule_version": rule.version,
            }

        if upper_method == "GET" and path == "/routes":
            return 200, {"routes": list(REGISTERED_ROUTES)}

        if upper_method == "GET" and path == "/api/v1/spin/state":
            return 200, self._reconcile.get_state_summary()

        if upper_method == "GET" and path == "/api/v1/spin/audit":
            events = self._store.list_audit_events(limit=50)
            checkpoints = [
                {
                    "batch_id": c.batch_id,
                    "rule_version": c.rule_version,
                    "step_index": c.step_index,
                    "status": c.status,
                    "created_at_iso": c.created_at_iso,
                }
                for c in self._store.list_checkpoints(limit=20)
            ]
            return 200, {"audit_events": events, "checkpoints": checkpoints}

        if upper_method == "POST" and path == "/api/v1/spin/batches":
            return self._handle_post_batch(body_bytes)

        if upper_method == "POST" and path == "/api/v1/spin/policies/rollback":
            return self._handle_post_rollback(body_bytes)

        if path == _SESSION_PREFIX or path.startswith(_SESSION_PREFIX + "/"):
            return self._dispatch_box_session(upper_method, path, body_bytes)

        return 404, {"error": "not_found", "method": upper_method, "path": path}

    def _dispatch_box_session(
        self, method: str, path: str, body_bytes: bytes
    ) -> tuple[int, dict[str, Any]]:
        remainder = path[len(_SESSION_PREFIX) :].strip("/")
        parts = [p for p in remainder.split("/") if p]
        try:
            if method == "POST" and not parts:
                return self._handle_open_box_session(body_bytes)
            if method == "GET" and not parts:
                return 200, {
                    "sessions": [s.snapshot() for s in self.segments.list_sessions()]
                }

            if len(parts) >= 1:
                session_id = parts[0]
                action = parts[1] if len(parts) >= 2 else ""
                if method == "GET" and not action:
                    return 200, {"session": self.segments.get_session(session_id).snapshot()}
                if method == "GET" and action == "alerts" and len(parts) == 2:
                    return 200, {
                        "alerts": [
                            a.to_dict() for a in self.segments.alert_records(session_id)
                        ]
                    }
                if method == "POST" and action == "segments" and len(parts) == 2:
                    return self._handle_submit_segment(session_id, body_bytes)
                if method == "POST" and action == "watermark" and len(parts) == 2:
                    return self._handle_advance_watermark(session_id, body_bytes)
                if method == "POST" and action == "evaluate-alert" and len(parts) == 2:
                    return self._handle_evaluate_alert(session_id, body_bytes)
                if method == "POST" and action == "complete" and len(parts) == 2:
                    return self._handle_complete_session(session_id, body_bytes)

            return 404, {"error": "not_found", "method": method, "path": path}
        except SegmentSessionNotFoundError as exc:
            return 404, {"error": "session_not_found", "detail": str(exc)}
        except SegmentIncompleteError as exc:
            return 409, {
                "error": "segment_incomplete",
                "detail": str(exc),
                "missing_segment_seqs": list(exc.missing_segment_seqs),
            }
        except (SegmentVersionVoidedError, SegmentConflictError) as exc:
            return 409, {"error": "segment_conflict", "detail": str(exc)}
        except SegmentReplayError as exc:
            return 400, {"error": "segment_validation_error", "detail": str(exc)}
        except (IntakeValidationError, TypeError, ValueError) as exc:
            return 400, {"error": "validation_error", "detail": str(exc)}
        except (
            IdempotencyConflictError,
            StaleBatchFrozenError,
            RuleVersionMismatchError,
            ReductionVersionConflictError,
            ClogGateVersionError,
            ReconciliationMismatchError,
        ) as exc:
            return 409, {"error": "conflict", "detail": str(exc)}

    def _handle_open_box_session(self, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body_bytes)
        box_batch_id = str(payload.get("box_batch_id", "")).strip()
        idempotency_key = str(payload.get("idempotency_key", "")).strip()
        if not box_batch_id or not idempotency_key:
            return 400, {
                "error": "validation_error",
                "detail": "box_batch_id and idempotency_key are required",
            }
        session = self.segments.open_session(
            session_id=payload.get("session_id"),
            box_batch_id=box_batch_id,
            idempotency_key=idempotency_key,
            policy=payload.get("policy"),
            expected_segment_count=payload.get("expected_segment_count"),
            expected_reading_count=payload.get("expected_reading_count"),
            expected_segment_ids=payload.get("expected_segment_ids"),
            expected_channels=payload.get("expected_channels"),
            rule_version=payload.get("rule_version"),
            micro_batch_size=int(payload.get("micro_batch_size", 8)),
            watermark_epoch=payload.get("watermark_epoch"),
        )
        return 201, {"session": session.snapshot(), "policy": session.policy.to_dict()}

    def _handle_submit_segment(
        self, session_id: str, body_bytes: bytes
    ) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body_bytes)
        ack = self.segments.submit_segment(session_id, payload)
        return 200, {"ack": ack.to_dict()}

    def _handle_advance_watermark(
        self, session_id: str, body_bytes: bytes
    ) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body_bytes)
        if "watermark_epoch" not in payload:
            return 400, {"error": "validation_error", "detail": "watermark_epoch is required"}
        future_held = self.segments.advance_watermark(
            session_id, int(payload["watermark_epoch"])
        )
        return 200, {"session_id": session_id, "future_held_count": future_held}

    def _handle_evaluate_alert(
        self, session_id: str, body_bytes: bytes
    ) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body_bytes)
        now_epoch = payload.get("now_epoch")
        result = self.segments.evaluate_alert(
            session_id,
            now_epoch=None if now_epoch is None else int(now_epoch),
            policy=payload.get("policy"),
        )
        return 200, result.to_dict()

    def _handle_complete_session(
        self, session_id: str, body_bytes: bytes
    ) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body_bytes)
        already_settled = self.segments.get_session(session_id).settlement is not None
        watermark = payload.get("watermark_epoch")
        settlement = self.segments.complete_session(
            session_id,
            watermark_epoch=None if watermark is None else int(watermark),
            force=bool(payload.get("force", False)),
            idempotency_key=payload.get("idempotency_key"),
        )
        status_code = 200 if already_settled or settlement.report.replayed else 201
        return status_code, settlement.to_dict()

    def _handle_post_batch(self, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = self._parse_json_body(body_bytes)
            batch_id = str(payload.get("batch_id", "")).strip()
            idempotency_key = str(payload.get("idempotency_key", "")).strip()
            readings = payload.get("readings")
            if not batch_id or not idempotency_key or not isinstance(readings, list):
                return 400, {
                    "error": "validation_error",
                    "detail": "batch_id, idempotency_key, and readings list are required",
                }
            micro_batch_size = int(payload.get("micro_batch_size", 8))
            watermark = payload.get("current_watermark_epoch")
            watermark_int = None if watermark is None else int(watermark)
            rule_ver = payload.get("rule_version")
            rule_ver_int = None if rule_ver is None else int(rule_ver)

            report = self._reconcile.process_batch(
                batch_id=batch_id,
                raw_readings=readings,
                idempotency_key=idempotency_key,
                micro_batch_size=micro_batch_size,
                current_watermark_epoch=watermark_int,
                rule_version=rule_ver_int,
            )
            status_code = 200 if report.replayed else 201
            return status_code, report.to_dict()
        except (IntakeValidationError, TypeError, ValueError) as exc:
            return 400, {"error": "validation_error", "detail": str(exc)}
        except (
            IdempotencyConflictError,
            StaleBatchFrozenError,
            RuleVersionMismatchError,
            ReductionVersionConflictError,
            ClogGateVersionError,
            ReconciliationMismatchError,
        ) as exc:
            return 409, {"error": "conflict", "detail": str(exc)}

    def _handle_post_rollback(self, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = self._parse_json_body(body_bytes)
            if "target_version" not in payload or "expected_current_version" not in payload:
                return 400, {
                    "error": "validation_error",
                    "detail": "target_version and expected_current_version are required",
                }
            target_version = int(payload["target_version"])
            expected_current = int(payload["expected_current_version"])
            reason = str(payload.get("reason", "api rollback"))
            receipt = self._reconcile.rollback_policy(target_version, expected_current, reason=reason)
            return 200, receipt.to_dict()
        except (IntakeValidationError, TypeError, ValueError) as exc:
            return 400, {"error": "validation_error", "detail": str(exc)}
        except VersionNotFoundError as exc:
            return 404, {"error": "version_not_found", "detail": str(exc)}
        except OptimisticLockError as exc:
            return 409, {"error": "optimistic_lock_conflict", "detail": str(exc)}


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str | Path | None = None,
    app: SpinHttpApp | None = None,
) -> tuple[ThreadingHTTPServer, SpinHttpApp]:
    resolved_app = app or SpinHttpApp(db_path=db_path if db_path is not None else default_db_path())

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            status_code, data = resolved_app.dispatch("GET", self.path)
            self._send_json(status_code, data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b""
            status_code, data = resolved_app.dispatch("POST", self.path, raw)
            self._send_json(status_code, data)

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer((host, port), _Handler)
    return server, resolved_app
