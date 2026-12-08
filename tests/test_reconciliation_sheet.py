from __future__ import annotations

import base64
import json
import tempfile
import threading
import tracemalloc
import unittest
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from filing_metric_stream.pipeline import FilingStreamPipeline, PipelineConfig
from filing_metric_stream.reconciliation import (
    EvidenceStreamExtractor,
    ReconciliationSheetService,
    VerificationStatus,
    build_reconciliation_sheet,
)
from filing_metric_stream.reconciliation_sheet.service import (
    ReconciliationSheetBuilder,
)
from filing_metric_stream.evidence_ledger import EvidenceLedger
from filing_metric_stream.server import create_http_server
from filing_metric_stream.slice_bench import SliceBenchSuite


BALANCE_EXACT = (
    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
    '<metric code="ASSETS" currency="CNY" scale="million">100.00</metric>'
    '<metric code="LIABILITIES" currency="CNY" scale="million">40.00</metric>'
    '<metric code="EQUITY" currency="CNY" scale="million">60.00</metric>'
    "</table_row>"
)

# Three 2-decimal million literals can absorb a 0.01 million (10,000 CNY)
# last-digit rounding gap inside the per-term half-unit envelope.
BALANCE_ROUNDING_GAP = (
    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
    '<metric code="ASSETS" currency="CNY" scale="million">125,400.50</metric>'
    '<metric code="LIABILITIES" currency="CNY" scale="million">42,150.25</metric>'
    '<metric code="EQUITY" currency="CNY" scale="million">83,250.26</metric>'
    "</table_row>"
)

NEGATIVE_TAX_ROW = (
    '<table_row period="2025Q4" section="income_statement" currency="CNY" scale="million">'
    '<metric code="OPERATING_PROFIT" currency="CNY" scale="million">1,000.00</metric>'
    '<metric code="TAX" currency="CNY" scale="million">(120.00)</metric>'
    '<metric code="NET_INCOME" currency="CNY" scale="million">880.00</metric>'
    "</table_row>"
)

BROKEN_BALANCE = (
    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
    '<metric code="ASSETS" currency="CNY" scale="million">1,000.00</metric>'
    '<metric code="LIABILITIES" currency="CNY" scale="million">600.00</metric>'
    '<metric code="EQUITY" currency="CNY" scale="million">350.00</metric>'
    "</table_row>"
)


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class ReconciliationTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_sheet_")
        self.tmp = Path(self._tmp.name)
        self.pipe = FilingStreamPipeline(PipelineConfig(data_dir=self.tmp))

    def tearDown(self) -> None:
        self.pipe.close()
        self._tmp.cleanup()

    def stream(self, fid: str, payload: str | bytes, step: int = 37, issuer: str = "Test Issuer") -> dict:
        self.pipe.open_filing(fid, issuer)
        data = payload.encode("utf-8") if isinstance(payload, str) else payload
        result: dict = {}
        for idx in range(0, len(data), step):
            part = data[idx : idx + step]
            result = self.pipe.ingest_chunk(fid, part, eof=(idx + step >= len(data)))
        return result

    def sheet(self, fid: str = "F1", version: int | None = None) -> dict:
        return self.pipe.get_reconciliation_sheet(fid, version=version)

    def balance_conclusion(self, sheet: dict) -> dict:
        matches = [c for c in sheet["conclusions"] if c["rule_name"] == "BALANCE_SHEET_EQUATION"]
        self.assertEqual(len(matches), 1)
        return matches[0]


class TestRoundingAndNegativeTax(ReconciliationTestBase):
    def test_normal_rounding_gap_does_not_block_compliant_report(self) -> None:
        result = self.stream("F-ROUND", BALANCE_ROUNDING_GAP)
        self.assertEqual(result["status"], "COMPLETED")
        self.assertEqual(result["committed_count"], 3)
        self.assertEqual(result["quarantined_count"], 0)

        sheet = self.sheet("F-ROUND")
        self.assertEqual(sheet["summary"]["total_conclusions"], 1)
        c = self.balance_conclusion(sheet)
        self.assertTrue(c["identity_passed"])
        self.assertEqual(c["delta"], "10000.0000")
        self.assertGreaterEqual(Decimal(c["tolerance"]), Decimal("10000.0000"))

    def test_large_plug_gap_still_quarantined_and_has_no_conclusion(self) -> None:
        result = self.stream("F-BROKEN", BROKEN_BALANCE)
        self.assertEqual(result["quarantined_count"], 1)
        self.assertEqual(result["committed_count"], 0)
        sheet = self.sheet("F-BROKEN")
        self.assertEqual(sheet["conclusions"], [])
        details = self.pipe.get_filing_metrics("F-BROKEN")
        self.assertEqual(details["anomalies"][0]["error_code"], "IDENTITY_MISMATCH")

    def test_negative_tax_line_is_accepted(self) -> None:
        result = self.stream("F-TAX", NEGATIVE_TAX_ROW)
        self.assertEqual(result["status"], "COMPLETED")
        self.assertEqual(result["quarantined_count"], 0)
        sheet = self.sheet("F-TAX")
        rules = {c["rule_name"]: c for c in sheet["conclusions"]}
        self.assertIn("NET_INCOME_EQUATION", rules)
        self.assertTrue(rules["NET_INCOME_EQUATION"]["identity_passed"])
        self.assertEqual(rules["NET_INCOME_EQUATION"]["delta"], "0.0000")

    def test_rounding_envelope_is_principled_not_unbounded(self) -> None:
        # A gap far larger than any last-digit rounding envelope still fails the
        # shared evaluator even with rounding tolerance enabled.
        from filing_metric_stream.fx_unit_guard.identity import evaluate_identity_rules

        checks = evaluate_identity_rules(
            section="balance_sheet",
            amounts={"ASSETS": Decimal("1000000000"), "LIABILITIES": Decimal("600000000"),
                     "EQUITY": Decimal("350000000")},
            half_widths={k: Decimal("5000") for k in ("ASSETS", "LIABILITIES", "EQUITY")},
            base_tolerance=Decimal("0.01"),
        )
        self.assertEqual(len(checks), 1)
        self.assertFalse(checks[0].passed)


class TestEvidenceScopeAndSufficiency(ReconciliationTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.stream("F1", BALANCE_EXACT)

    def test_missing_notes_show_pending_with_chinese_label(self) -> None:
        sheet = self.sheet()
        self.assertEqual(sheet["sheet_version"], 0)
        self.assertEqual(sheet["summary"], {
            "total_conclusions": 1, "verified": 0, "pending": 1, "publishable": 0,
            "evidence_count": 0, "unlinked_evidence": 0, "cross_scope_rejected": 0,
        })
        c = self.balance_conclusion(sheet)
        self.assertEqual(c["status"], "PENDING")
        self.assertEqual(c["status"], "待核")  # flex comparison against the Chinese label
        self.assertEqual(c["status_zh"], "待核")
        self.assertFalse(c["publishable"])
        self.assertEqual(set(c["missing_codes"]), {"ASSETS", "LIABILITIES", "EQUITY"})
        self.assertIn("待核", c["decision_reason_zh"])

    def test_cross_section_and_cross_period_plugging_cannot_testify(self) -> None:
        traps = [
            {"evidence_id": "X-PERIOD", "period": "2024Q4", "section": "balance_sheet",
             "code": "ASSETS", "source": "prior-year-note", "amount": "100.00"},
            {"evidence_id": "X-SECTION", "period": "2025Q4", "section": "income_statement",
             "code": "ASSETS", "source": "other-chapter", "amount": "100.00"},
        ]
        batch = self.pipe.add_evidence("F1", traps)
        self.assertEqual(batch["sheet_version"], 1)

        sheet = self.sheet()
        c = self.balance_conclusion(sheet)
        self.assertEqual(c["status"], "PENDING")
        self.assertEqual(c["basis"], [])
        self.assertEqual(set(c["missing_codes"]), {"ASSETS", "LIABILITIES", "EQUITY"})
        rejected = {e["evidence_id"]: e for e in sheet["cross_scope_evidence"]}
        self.assertEqual(set(rejected), {"X-PERIOD", "X-SECTION"})
        self.assertTrue(all(e["rejection_reason"] == "CROSS_SCOPE_NOT_EVIDENCE" for e in rejected.values()))
        # The raw JSON document still surfaces the Chinese pending label.
        self.assertIn("待核", json.dumps(sheet, ensure_ascii=False))

    def test_same_scope_code_evidence_publishes_conclusion(self) -> None:
        self.pipe.add_evidence("F1", [
            {"evidence_id": "B1", "period": "2025Q4", "section": "balance_sheet",
             "code": "ASSETS", "source": "附注五", "amount": "100.00"},
            {"evidence_id": "B2", "period": "2025Q4", "section": "balance_sheet",
             "code": "LIABILITIES", "source": "附注六", "amount": "40.00"},
            {"evidence_id": "B3", "period": "2025Q4", "section": "balance_sheet",
             "code": "EQUITY", "source": "附注七", "amount": "60.00"},
        ])
        sheet = self.sheet()
        self.assertEqual(sheet["sheet_version"], 1)
        c = self.balance_conclusion(sheet)
        self.assertEqual(c["status"], "VERIFIED")
        self.assertEqual(c["status"], "已核实")
        self.assertEqual(c["status_zh"], "已核实")
        self.assertTrue(c["publishable"])
        self.assertEqual([b["evidence_id"] for b in c["basis"]], ["B1", "B2", "B3"])
        self.assertTrue(all(b["evidence_version"] == 1 for b in c["basis"]))
        # Conclusion and sheet are stamped with the same version coordinate.
        self.assertEqual(c["sheet_version"], sheet["sheet_version"])
        self.assertEqual(sheet["summary"]["verified"], 1)
        self.assertEqual(sheet["summary"]["publishable"], 1)

    def test_rule_level_basis_covers_all_required_codes(self) -> None:
        self.pipe.add_evidence("F1", [{
            "evidence_id": "R1", "period": "2025Q4", "section": "balance_sheet",
            "rule": "BALANCE_SHEET_EQUATION", "source": "附注：勾稽相符说明",
        }])
        c = self.balance_conclusion(self.sheet())
        self.assertEqual(c["status"], "VERIFIED")
        self.assertEqual(len(c["basis"]), 1)
        self.assertEqual(c["basis"][0]["match_type"], "rule")

    def test_contradictory_evidence_amount_does_not_count(self) -> None:
        self.pipe.add_evidence("F1", [
            {"evidence_id": "BAD-A", "period": "2025Q4", "section": "balance_sheet",
             "code": "ASSETS", "amount": "999.00"},
            {"evidence_id": "B2", "period": "2025Q4", "section": "balance_sheet",
             "code": "LIABILITIES", "amount": "40.00"},
            {"evidence_id": "B3", "period": "2025Q4", "section": "balance_sheet",
             "code": "EQUITY", "amount": "60.00"},
        ])
        sheet = self.sheet()
        c = self.balance_conclusion(sheet)
        self.assertEqual(c["status"], "PENDING")
        self.assertIn("ASSETS", c["missing_codes"])
        unlinked_ids = {e["evidence_id"] for e in sheet["unlinked_evidence"]}
        self.assertIn("BAD-A", unlinked_ids)

    def test_inline_evidence_tags_in_stream_are_captured(self) -> None:
        payload = BALANCE_EXACT + (
            '<evidence evidence_id="E1" period="2025Q4" section="balance_sheet" code="ASSETS" source="n5">100.00</evidence>'
            '<disclosure id="E2" period="2025Q4" section="balance_sheet" metric_code="LIABILITIES">40.00</disclosure>'
            '<supplement evidence_id="E3" period="2025Q4" section="balance_sheet" code="EQUITY" source="n7"/>'
        )
        result = self.stream("F-INLINE", payload, step=29)
        self.assertEqual(result["quarantined_count"], 0)
        sheet = self.sheet("F-INLINE")
        self.assertEqual(sheet["summary"]["evidence_count"], 3)
        c = self.balance_conclusion(sheet)
        self.assertEqual(c["status"], "VERIFIED")
        self.assertEqual({b["evidence_id"] for b in c["basis"]}, {"E1", "E2", "E3"})


class TestVersionsConcurrencyAndStreaming(ReconciliationTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.stream("F1", BALANCE_EXACT)
        self.correct_evidence = [
            {"evidence_id": "B1", "period": "2025Q4", "section": "balance_sheet", "code": "ASSETS"},
            {"evidence_id": "B2", "period": "2025Q4", "section": "balance_sheet", "code": "LIABILITIES"},
            {"evidence_id": "B3", "period": "2025Q4", "section": "balance_sheet", "code": "EQUITY"},
        ]

    def test_pinned_version_preserves_old_conclusion_and_basis(self) -> None:
        self.pipe.add_evidence("F1", [
            {"evidence_id": "X1", "period": "2024Q4", "section": "balance_sheet", "code": "ASSETS"},
        ])
        self.pipe.add_evidence("F1", self.correct_evidence)

        v0 = self.sheet(version=0)
        self.assertEqual(v0["sheet_version"], 0)
        self.assertEqual(self.balance_conclusion(v0)["status"], "PENDING")

        v1 = self.sheet(version=1)
        self.assertEqual(v1["sheet_version"], 1)
        c1 = self.balance_conclusion(v1)
        self.assertEqual(c1["status"], "PENDING")  # only the cross-period trap visible
        self.assertEqual(c1["basis"], [])
        self.assertEqual(len(v1["cross_scope_evidence"]), 1)

        latest = self.sheet()
        self.assertEqual(latest["sheet_version"], 2)
        self.assertEqual(self.balance_conclusion(latest)["status"], "VERIFIED")

        v2 = self.sheet(version=2)
        self.assertEqual(self.balance_conclusion(v2)["status"], "VERIFIED")

    def test_duplicate_evidence_id_is_idempotent(self) -> None:
        first = self.pipe.add_evidence("F1", [
            {"evidence_id": "DUP", "period": "2025Q4", "section": "balance_sheet", "code": "ASSETS"},
        ])
        second = self.pipe.add_evidence("F1", [
            {"evidence_id": "DUP", "period": "2025Q4", "section": "balance_sheet", "code": "ASSETS"},
        ])
        self.assertEqual(first["inserted"], 1)
        self.assertEqual(second["inserted"], 0)
        self.assertEqual(second["duplicates"], 1)
        evidence = self.pipe.reconciliation.db.list_evidence("F1")
        self.assertEqual([e.evidence_id for e in evidence if e.evidence_id == "DUP"], ["DUP"])

    def test_concurrent_supplements_and_queries_always_share_one_version(self) -> None:
        errors: list[Exception] = []

        def writer(thread_idx: int) -> None:
            try:
                for i in range(12):
                    self.pipe.add_evidence("F1", [{
                        "evidence_id": f"CW-{thread_idx}-{i}",
                        "period": "2025Q4", "section": "balance_sheet",
                        "code": "ASSETS", "source": f"conc-{thread_idx}-{i}",
                    }])
            except Exception as exc:  # pragma: no cover - recorded for assertion
                errors.append(exc)

        def reader() -> None:
            try:
                for _ in range(40):
                    sheet = self.pipe.get_reconciliation_sheet("F1")
                    version = sheet["sheet_version"]
                    for c in sheet["conclusions"]:
                        if c["sheet_version"] != version:
                            errors.append(AssertionError("conclusion/sheet version mismatch"))
                        for b in c["basis"]:
                            if b["evidence_version"] > version:
                                errors.append(AssertionError("basis newer than snapshot version"))
                    ids = {e["evidence_id"] for e in sheet["evidence"]}
                    for c in sheet["conclusions"]:
                        for b in c["basis"]:
                            if b["evidence_id"] not in ids and not b["evidence_id"].startswith("auto-"):
                                errors.append(AssertionError("basis missing from snapshot evidence set"))
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
        threads += [threading.Thread(target=reader) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
            self.assertFalse(t.is_alive(), "concurrency thread hung")
        self.assertEqual(errors, [])

        final = self.sheet()
        # 4 writer threads x 12 batches, each batch bumps the per-filing version.
        self.assertGreaterEqual(final["sheet_version"], 4 * 12)

    def test_supplement_byte_stream_is_cut_invariant(self) -> None:
        from filing_metric_stream.reconciliation import SupplementStreamParser

        xml = (
            '<supplement evidence_id="S1" period="2025Q4" section="balance_sheet" code="ASSETS">'
            "100.00</supplement>"
            '<evidence evidence_id="S2" period="2025Q4" section="balance_sheet" code="LIABILITIES"/>'
        ).encode("utf-8")

        whole = SupplementStreamParser("F1").feed(xml, final=True)[0]
        one_byte = SupplementStreamParser("F1")
        sliced: list = []
        for i in range(len(xml)):
            records, _ = one_byte.feed(xml[i : i + 1], final=(i == len(xml) - 1))
            sliced.extend(records)
        projection = lambda rs: [(r.evidence_id, r.period, r.section, r.metric_code, r.amount_text) for r in rs]
        self.assertEqual(projection(sliced), projection(whole))
        self.assertEqual({r.evidence_id for r in whole}, {"S1", "S2"})

    def test_pipeline_supplement_chunk_path_persists_evidence(self) -> None:
        sup = (
            '<evidence evidence_id="L1" period="2025Q4" section="balance_sheet" code="EQUITY">60.00</evidence>'
        ).encode()
        result = self.pipe.ingest_supplement_chunk("F1", sup, eof=True)
        self.assertEqual(result["evidence_extracted"], 1)
        self.assertEqual(result["evidence_inserted"], 1)
        sheet = self.sheet()
        self.assertIn("L1", {e["evidence_id"] for e in sheet["evidence"]})


class TestCutEquivalenceWithSheet(unittest.TestCase):
    def test_sheet_digest_participates_in_cut_equivalence(self) -> None:
        payload = (
            b"\xef\xbb\xbf"
            + (
                "<table_row period=\"2025Q4\" section=\"balance_sheet\" currency=\"CNY\" scale=\"million\">"
                "<metric code=\"ASSETS\" currency=\"CNY\" scale=\"million\">100.00</metric>"
                "<metric code=\"LIABILITIES\" currency=\"CNY\" scale=\"million\">40.00</metric>"
                "<metric code=\"EQUITY\" currency=\"CNY\" scale=\"million\">60.00</metric>"
                "</table_row>"
                '<evidence evidence_id="E1" period="2025Q4" section="balance_sheet" code="ASSETS">100.00</evidence>'
                '<disclosure id="E2" period="2025Q4" section="balance_sheet" metric_code="LIABILITIES">40.00</disclosure>'
                '<supplement evidence_id="E3" period="2025Q4" section="balance_sheet" code="EQUITY"/>'
            ).encode("utf-8")
        )
        suite = SliceBenchSuite()
        report = suite.verify_cut_equivalence(payload, seed=202611, random_trials=8)
        self.assertTrue(report.equivalent, report.mismatched_modes)
        self.assertEqual(report.mismatched_modes, ())
        self.assertEqual(report.conclusion_count, 1)
        self.assertTrue(report.whole_sheet_digest)
        self.assertEqual(report.whole_sheet_digest, report.one_byte_sheet_digest)

        whole = suite.execute_chunks([payload], cut_mode="whole")
        one_byte = suite.execute_chunks([payload[i : i + 1] for i in range(len(payload))], cut_mode="1byte")
        self.assertEqual(whole.conclusion_tuples, one_byte.conclusion_tuples)
        self.assertEqual(whole.sheet_digest_sha256, one_byte.sheet_digest_sha256)

    def test_existing_fuzz_corpus_remains_cut_equivalent_with_sheet_layer(self) -> None:
        report = SliceBenchSuite().run_adversarial_fuzz(seed=7, random_trials=3)
        self.assertTrue(report.all_cut_equivalent)
        self.assertEqual(report.passed_cases, report.total_cases)


class TestHttpReconciliationApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_sheet_http_")
        self.srv = create_http_server("127.0.0.1", 0, Path(self._tmp.name))
        self.port = self.srv.server_address[1]
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()
        self.srv.pipeline.close()
        self.thread.join(timeout=5)
        self._tmp.cleanup()

    def _open_and_stream(self, fid: str = "HTTP-SHEET") -> None:
        code, opened = _http_json(f"{self.base}/api/v1/filings", "POST",
                                  {"filing_id": fid, "issuer": "Http Sheet Co"})
        self.assertEqual(code, 201, opened)
        raw = BALANCE_EXACT.encode("utf-8")
        mid = len(raw) // 2
        c1, r1 = _http_json(f"{self.base}/api/v1/filings/{fid}/chunks", "POST",
                            {"chunk_base64": base64.b64encode(raw[:mid]).decode("ascii"), "eof": False})
        self.assertEqual(c1, 200, r1)
        c2, r2 = _http_json(f"{self.base}/api/v1/filings/{fid}/chunks", "POST",
                            {"chunk_base64": base64.b64encode(raw[mid:]).decode("ascii"), "eof": True})
        self.assertEqual(c2, 200, r2)
        self.assertEqual(r2["committed_count"], 3)

    def test_sheet_lifecycle_aliases_publish_and_404(self) -> None:
        self._open_and_stream()
        fid = "HTTP-SHEET"

        code, routes = _http_json(f"{self.base}/routes")
        self.assertEqual(code, 200)
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/filings/<id>/reconciliation", paths)
        self.assertIn("/api/v1/filings/<id>/evidence", paths)
        self.assertGreaterEqual(len(routes["routes"]), 11)

        code, sheet = _http_json(f"{self.base}/api/v1/filings/{fid}/reconciliation")
        self.assertEqual(code, 200)
        self.assertEqual(sheet["sheet_version"], 0)
        self.assertEqual(sheet["conclusions"][0]["status"], "PENDING")
        self.assertEqual(sheet["conclusions"][0]["status_zh"], "待核")

        # The original metrics interface embeds the sheet as well.
        code, metrics = _http_json(f"{self.base}/api/v1/filings/{fid}/metrics")
        self.assertEqual(code, 200)
        self.assertEqual(metrics["metrics_count"], 3)
        self.assertIn("reconciliation_sheet", metrics)

        evidence = {"evidence": [
            {"evidence_id": "H1", "period": "2025Q4", "section": "balance_sheet", "code": "ASSETS"},
            {"evidence_id": "H2", "period": "2025Q4", "section": "balance_sheet", "code": "LIABILITIES"},
            {"evidence_id": "H3", "period": "2025Q4", "section": "balance_sheet", "code": "EQUITY"},
            {"evidence_id": "HX", "period": "2023Q1", "section": "balance_sheet", "code": "ASSETS"},
        ]}
        code, posted = _http_json(f"{self.base}/api/v1/filings/{fid}/evidence", "POST", evidence)
        self.assertEqual(code, 201, posted)
        self.assertEqual(posted["sheet_version"], 1)

        for path in (f"/api/v1/filings/{fid}/reconciliation", f"/api/v1/filings/{fid}/sheet"):
            code, sheet = _http_json(f"{self.base}{path}")
            self.assertEqual(code, 200)
            c = sheet["conclusions"][0]
            self.assertEqual(c["status"], "VERIFIED")
            self.assertEqual(c["status_zh"], "已核实")
            self.assertTrue(c["publishable"])
            self.assertEqual({b["evidence_id"] for b in c["basis"]}, {"H1", "H2", "H3"})
            self.assertEqual(sheet["cross_scope_evidence"][0]["evidence_id"], "HX")

        code, hist = _http_json(f"{self.base}/api/v1/filings/{fid}/reconciliation?version=0")
        self.assertEqual(code, 200)
        self.assertEqual(hist["sheet_version"], 0)
        self.assertEqual(hist["conclusions"][0]["status"], "PENDING")

        code, pub = _http_json(f"{self.base}/api/v1/filings/{fid}/reconciliation/publish", "POST",
                               {"publisher": "research-qdii"})
        self.assertEqual(code, 201, pub)
        self.assertEqual(pub["publication"]["sheet_version"], 1)
        self.assertTrue(pub["publication"]["digest_sha256"])

        code, missing = _http_json(f"{self.base}/api/v1/filings/DOES-NOT-EXIST/reconciliation")
        self.assertEqual(code, 404)
        self.assertEqual(missing["error"]["code"], "SESSION_NOT_FOUND")

    def test_supplement_chunk_endpoint_streams_evidence(self) -> None:
        self._open_and_stream("HTTP-SUP")
        sup = (
            '<supplement evidence_id="HTTP-S1" period="2025Q4" section="balance_sheet" code="ASSETS">'
            "100.00</supplement>"
        ).encode("utf-8")
        code, res = _http_json(
            f"{self.base}/api/v1/filings/HTTP-SUP/supplement-chunks",
            "POST", {"chunk_base64": base64.b64encode(sup).decode("ascii"), "eof": True},
        )
        self.assertEqual(code, 200, res)
        self.assertEqual(res["evidence_extracted"], 1)
        self.assertEqual(res["evidence_inserted"], 1)

        code, sheet = _http_json(f"{self.base}/api/v1/filings/HTTP-SUP/reconciliation")
        self.assertEqual(code, 200)
        evidence_ids = {e["evidence_id"] for e in sheet["evidence"]}
        self.assertIn("HTTP-S1", evidence_ids)
        c = sheet["conclusions"][0]
        self.assertEqual(len(c["basis"]), 1)
        self.assertEqual(c["missing_codes"], ["LIABILITIES", "EQUITY"])  # ASSETS now evidenced


class TestModuleAliasesAndMemory(unittest.TestCase):
    def test_alternative_import_paths_resolve_to_same_service(self) -> None:
        from filing_metric_stream import ReconciliationSheetService as TopLevel
        from filing_metric_stream.reconciliation import ReconciliationSheetService as Canonical

        self.assertIs(TopLevel, Canonical)
        self.assertIs(ReconciliationSheetBuilder, Canonical)
        self.assertIs(EvidenceLedger, Canonical)
        self.assertTrue(issubclass(ReconciliationSheetService, object))
        self.assertIn(VerificationStatus.VERIFIED, list(VerificationStatus))

    def test_sheet_workload_peak_memory_stays_bounded(self) -> None:
        suite = SliceBenchSuite()
        baseline = suite.run_throughput_benchmark(items=400, chunk_size=256)

        # Build a large cut-signature workload that also carries evidence tags and
        # derive the full sheet (the new memory-sensitive path).
        rows = b"".join(suite.generate_synthetic_filing_row(i) for i in range(600))
        evidence = (
            '<evidence evidence_id="M1" period="2025Q4" section="balance_sheet" code="ASSETS"/>'
            '<evidence evidence_id="M2" period="2025Q4" section="income_statement" code="REVENUE"/>'
        ).encode()
        payload = rows + evidence

        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()
        report = suite.verify_cut_equivalence(payload, seed=11, random_trials=1)
        _, peak = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()

        self.assertTrue(report.equivalent)
        self.assertGreater(report.conclusion_count, 0)
        # The sheet path must remain comfortably within the original benchmark's
        # memory envelope regime (absolute guard; baseline is streaming and tiny).
        self.assertLess(peak, 32 * 1024 * 1024)
        self.assertGreater(baseline.peak_memory_bytes, 0)


if __name__ == "__main__":
    unittest.main()
