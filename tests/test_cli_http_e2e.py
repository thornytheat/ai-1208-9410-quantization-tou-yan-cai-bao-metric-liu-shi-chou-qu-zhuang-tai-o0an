from __future__ import annotations

import base64
from decimal import Decimal
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
import unittest.mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from filing_metric_stream.cli import main as cli_main
from filing_metric_stream.pipeline import FilingStreamPipeline, PipelineConfig
from filing_metric_stream.server import create_http_server


def _http_json(url: str, method: str = "GET", payload: dict[str, object] | None = None) -> tuple[int, dict[str, object]]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestCliHttpE2E(unittest.TestCase):
    def test_pipeline_end_to_end_with_lazy_fx_staleness_invalidation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="e2e_pipe_") as tmp:
            pipe = FilingStreamPipeline(PipelineConfig(data_dir=Path(tmp)))
            try:
                pipe.open_filing("F-LAZY", "CrossBorder Co")
                # Publish new FX version without eager invalidation so fx_unit_guard catches staleness
                pipe.publish_fx_version(
                    version_id="fx-v2-lazy",
                    base_currency="CNY",
                    rates_to_base={"CNY": Decimal("1"), "USD": Decimal("7.35"), "HKD": Decimal("0.94")},
                    expected_active_revision=1,
                    invalidate_stale=False,
                )
                res = pipe.ingest_chunk(
                    "F-LAZY",
                    b'<metric code="CASH" currency="USD" scale="thousand">$100.00</metric>',
                    eof=True,
                )
                self.assertEqual(res["status"], "INVALIDATED")
                self.assertEqual(res["committed_count"], 0)
                self.assertEqual(res["quarantined_count"], 1)
                details = pipe.get_filing_metrics("F-LAZY")
                self.assertEqual(details["anomalies"][0]["error_code"], "STALE_FX_VERSION")
            finally:
                pipe.close()

    def test_cli_demo_prints_valid_json(self) -> None:
        buf = io.StringIO()
        old_stdout = unittest.mock.patch("sys.stdout", buf)
        with old_stdout:
            rc = cli_main(["demo"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["command"], "demo")
        self.assertEqual(parsed["journal_mode"], "wal")
        self.assertEqual(parsed["fx_version_propagation"]["stale_session_status"], "INVALIDATED")

    def test_cli_bench_prints_valid_json(self) -> None:
        buf = io.StringIO()
        with unittest.mock.patch("sys.stdout", buf):
            rc = cli_main(["bench", "--items", "120", "--chunk-size", "256"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["command"], "bench")
        self.assertEqual(parsed["metrics"]["rows_processed"], 120)
        self.assertGreater(parsed["metrics"]["peak_memory_bytes"], 0)

    def test_cli_fuzz_prints_valid_json_and_all_cut_equivalent(self) -> None:
        buf = io.StringIO()
        with unittest.mock.patch("sys.stdout", buf):
            rc = cli_main(["fuzz", "--seed", "99", "--trials", "4"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertTrue(parsed["report"]["all_cut_equivalent"])
        self.assertEqual(parsed["report"]["passed_cases"], parsed["report"]["total_cases"])

    def test_http_server_healthz_routes_and_full_filing_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory(prefix="e2e_http_") as tmp:
            srv = create_http_server(host="127.0.0.1", port=0, data_dir=Path(tmp))
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                code, health = _http_json(f"{base}/healthz")
                self.assertEqual(code, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

                code, routes = _http_json(f"{base}/routes")
                self.assertEqual(code, 200)
                self.assertGreaterEqual(len(routes["routes"]), 6)

                code, opened = _http_json(
                    f"{base}/api/v1/filings",
                    method="POST",
                    payload={"filing_id": "HTTP-001", "issuer": "Alpha Quant"},
                )
                self.assertEqual(code, 201)
                self.assertEqual(opened["filing_id"], "HTTP-001")

                # Stream split base64 UTF-8 chunks across ¥ and accounting negative parentheses
                raw = (
                    b"\xef\xbb\xbf"
                    + (
                        '<table_row period="2025Q4" section="income_statement" currency="CNY" scale="million">'
                        '<metric code="REVENUE" currency="CNY" scale="million">¥1,000.00</metric>'
                        '<metric code="COST" currency="CNY" scale="million">(400.00)</metric>'
                        '<metric code="GROSS_PROFIT" currency="CNY" scale="million">¥600.00</metric>'
                        "</table_row>"
                    ).encode("utf-8")
                )
                mid = len(raw) // 2
                c1, r1 = _http_json(
                    f"{base}/api/v1/filings/HTTP-001/chunks",
                    method="POST",
                    payload={"chunk_base64": base64.b64encode(raw[:mid]).decode("ascii"), "eof": False},
                )
                self.assertEqual(c1, 200)
                self.assertEqual(r1["committed_count"], 0)

                c2, r2 = _http_json(
                    f"{base}/api/v1/filings/HTTP-001/chunks",
                    method="POST",
                    payload={"chunk_base64": base64.b64encode(raw[mid:]).decode("ascii"), "eof": True},
                )
                self.assertEqual(c2, 200)
                self.assertEqual(r2["committed_count"], 3)
                self.assertEqual(r2["status"], "COMPLETED")

                cm, metrics_resp = _http_json(f"{base}/api/v1/filings/HTTP-001/metrics")
                self.assertEqual(cm, 200)
                self.assertEqual(metrics_resp["metrics_count"], 3)
                self.assertEqual(metrics_resp["anomalies_count"], 0)
            finally:
                srv.shutdown()
                srv.server_close()
                srv.pipeline.close()

    def test_http_fx_version_update_invalidates_open_session(self) -> None:
        with tempfile.TemporaryDirectory(prefix="e2e_http_fx_") as tmp:
            srv = create_http_server(host="127.0.0.1", port=0, data_dir=Path(tmp))
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                _http_json(
                    f"{base}/api/v1/filings",
                    method="POST",
                    payload={"filing_id": "HTTP-STALE", "issuer": "Beta Corp"},
                )
                code, fx_resp = _http_json(
                    f"{base}/api/v1/fx-versions",
                    method="POST",
                    payload={
                        "version_id": "fx-2025Q4-v2",
                        "base_currency": "CNY",
                        "rates_to_base": {"CNY": "1", "USD": "7.29", "HKD": "0.94"},
                        "expected_active_revision": 1,
                    },
                )
                self.assertEqual(code, 201)
                self.assertEqual(fx_resp["invalidated_filings"], ["HTTP-STALE"])

                # Conflict when reusing stale expected_active_revision
                c_err, err_body = _http_json(
                    f"{base}/api/v1/fx-versions",
                    method="POST",
                    payload={
                        "version_id": "fx-2025Q4-v3",
                        "base_currency": "CNY",
                        "rates_to_base": {"CNY": "1", "USD": "7.30"},
                        "expected_active_revision": 1,
                    },
                )
                self.assertEqual(c_err, 409)
                self.assertEqual(err_body["error"]["code"], "OPTIMISTIC_LOCK_CONFLICT")
            finally:
                srv.shutdown()
                srv.server_close()
                srv.pipeline.close()

    def test_http_404_on_unknown_filing_and_route(self) -> None:
        with tempfile.TemporaryDirectory(prefix="e2e_http_404_") as tmp:
            srv = create_http_server(host="127.0.0.1", port=0, data_dir=Path(tmp))
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                c1, _ = _http_json(f"{base}/api/v1/filings/MISSING/metrics")
                self.assertEqual(c1, 404)
                c2, _ = _http_json(f"{base}/nonexistent")
                self.assertEqual(c2, 404)
            finally:
                srv.shutdown()
                srv.server_close()
                srv.pipeline.close()


if __name__ == "__main__":
    unittest.main()
