"""Unit tests for CLI commands and standard-library HTTP API dispatch."""

from __future__ import annotations

import contextlib
import io
import json
import threading
import unittest
import urllib.error
import urllib.request

from spin_pump_reduce.cli import main as cli_main
from spin_pump_reduce.http_api import SpinHttpApp, create_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def test_http_healthz_routes_and_unknown_404(self) -> None:
        app = SpinHttpApp(":memory:")
        try:
            code, health = app.dispatch("GET", "/healthz")
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code_r, routes = app.dispatch("GET", "/routes")
            self.assertEqual(code_r, 200)
            paths = {r["path"] for r in routes["routes"]}
            self.assertIn("/api/v1/spin/batches", paths)

            code_404, err = app.dispatch("GET", "/api/v1/spin/missing")
            self.assertEqual(code_404, 404)
            self.assertEqual(err["error"], "not_found")
        finally:
            app.close()

    def test_http_batch_commit_idempotent_replay_and_audit(self) -> None:
        app = SpinHttpApp(":memory:")
        try:
            payload = {
                "batch_id": "http-b1",
                "idempotency_key": "http-k1",
                "micro_batch_size": 2,
                "readings": [
                    {"sample_id": "H1", "beam_id": "B1", "pump_slot": "P01", "window_epoch": 60, "inlet_mpa": 4.0, "outlet_mpa": 19.0},
                    {"sample_id": "H2", "beam_id": "B1", "pump_slot": "P02", "window_epoch": 60, "inlet_mpa": 4.0, "outlet_mpa": 20.0},
                ],
            }
            raw = json.dumps(payload).encode("utf-8")
            c1, b1 = app.dispatch("POST", "/api/v1/spin/batches", raw)
            self.assertEqual(c1, 201)
            self.assertFalse(b1["replayed"])

            c2, b2 = app.dispatch("POST", "/api/v1/spin/batches", raw)
            self.assertEqual(c2, 200)
            self.assertTrue(b2["replayed"])

            c_state, state = app.dispatch("GET", "/api/v1/spin/state")
            self.assertEqual(c_state, 200)
            self.assertEqual(state["committed_batch_count"], 1)

            c_aud, aud = app.dispatch("GET", "/api/v1/spin/audit")
            self.assertEqual(c_aud, 200)
            self.assertGreaterEqual(len(aud["audit_events"]), 1)
        finally:
            app.close()

    def test_http_rollback_endpoint_and_optimistic_lock_conflict(self) -> None:
        app = SpinHttpApp(":memory:")
        try:
            v2 = app.store.publish_rule_version(1, {"dp_scale_mpa": "3.0"}, "v2")
            batch_body = json.dumps(
                {
                    "batch_id": "http-rb",
                    "idempotency_key": "http-rb-k",
                    "rule_version": v2.version,
                    "readings": [
                        {"sample_id": "R1", "beam_id": "B1", "pump_slot": "P01", "window_epoch": 60, "inlet_mpa": 4.0, "outlet_mpa": 19.0}
                    ],
                }
            ).encode("utf-8")
            c_post, _ = app.dispatch("POST", "/api/v1/spin/batches", batch_body)
            self.assertEqual(c_post, 201)

            bad_rb = json.dumps({"target_version": 1, "expected_current_version": 99}).encode("utf-8")
            c_conflict, _ = app.dispatch("POST", "/api/v1/spin/policies/rollback", bad_rb)
            self.assertEqual(c_conflict, 409)

            ok_rb = json.dumps({"target_version": 1, "expected_current_version": 2, "reason": "rollback test"}).encode("utf-8")
            c_ok, rb_data = app.dispatch("POST", "/api/v1/spin/policies/rollback", ok_rb)
            self.assertEqual(c_ok, 200)
            self.assertEqual(rb_data["frozen_batch_ids"], ["http-rb"])
        finally:
            app.close()

    def test_ephemeral_port_http_smoke(self) -> None:
        server, app = create_http_server(host="127.0.0.1", port=0, db_path=":memory:")
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")
        finally:
            server.shutdown()
            server.server_close()
            app.close()
            thread.join(timeout=1.0)

    def test_cli_demo_and_fault_replay_exit_zero(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(cli_main(["demo"]), 0)
            self.assertEqual(cli_main(["fault-replay", "--seed", "7"]), 0)
        self.assertIn("demo-manifold-001", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
