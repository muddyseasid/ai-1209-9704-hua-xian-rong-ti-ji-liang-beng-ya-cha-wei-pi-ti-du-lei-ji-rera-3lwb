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
)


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

        return 404, {"error": "not_found", "method": upper_method, "path": path}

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
