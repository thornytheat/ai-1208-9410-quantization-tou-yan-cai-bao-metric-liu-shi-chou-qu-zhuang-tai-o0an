from __future__ import annotations

import unittest

from filing_metric_stream.slice_bench import SliceBenchSuite


class TestSliceBench(unittest.TestCase):
    def test_cut_equivalence_on_bom_multibyte_and_accounting_parentheses(self) -> None:
        suite = SliceBenchSuite()
        payload = (
            b"\xef\xbb\xbf"
            + (
                '附注：人民币¥与欧元€及万亿测试。\n'
                '<table_row period="2025Q4" section="income_statement" currency="USD" scale="thousand">'
                '<metric code="REVENUE" currency="USD" scale="thousand">$10,000.00</metric>'
                '<metric code="COST" currency="USD" scale="thousand">(3,650.00)</metric>'
                '<metric code="GROSS_PROFIT" currency="USD" scale="thousand">$6,350.00</metric>'
                "</table_row>\n"
                '叙述：<metric code="CASH" currency="HKD" scale="million">HK$120.50</metric>'
            ).encode("utf-8")
        )
        report = suite.verify_cut_equivalence(payload, seed=42, random_trials=10)
        self.assertTrue(report.equivalent)
        self.assertEqual(report.mismatched_modes, ())
        self.assertEqual(report.whole_digest, report.one_byte_digest)
        self.assertEqual(report.metric_count, 4)
        self.assertEqual(report.anomaly_count, 0)

    def test_cut_equivalence_on_malformed_and_recovered_rows(self) -> None:
        suite = SliceBenchSuite()
        payload = (
            '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
            '<metric code="ASSETS">500.00'
            "</table_row>\n"
            '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
            '<metric code="ASSETS">100.00</metric>'
            '<metric code="LIABILITIES">40.00</metric>'
            '<metric code="EQUITY">60.00</metric>'
            "</table_row>"
        ).encode("utf-8")
        report = suite.verify_cut_equivalence(payload, seed=7, random_trials=8)
        self.assertTrue(report.equivalent)
        self.assertEqual(report.metric_count, 3)
        self.assertGreaterEqual(report.anomaly_count, 1)

    def test_throughput_benchmark_returns_positive_metrics_and_bounded_memory(self) -> None:
        suite = SliceBenchSuite()
        bench = suite.run_throughput_benchmark(items=300, chunk_size=256)
        self.assertEqual(bench.rows_processed, 300)
        self.assertEqual(bench.metrics_emitted, 900)
        self.assertEqual(bench.anomalies_quarantined, 0)
        self.assertGreater(bench.rows_per_sec, 0.0)
        self.assertGreaterEqual(bench.p95_chunk_ms, bench.p50_chunk_ms)
        self.assertLess(bench.peak_memory_bytes, 16 * 1024 * 1024)

    def test_adversarial_fuzz_suite_all_cases_pass_and_cut_equivalent(self) -> None:
        suite = SliceBenchSuite()
        report = suite.run_adversarial_fuzz(seed=202611, random_trials=5)
        self.assertEqual(report.total_cases, 8)
        self.assertEqual(report.passed_cases, 8)
        self.assertTrue(report.all_cut_equivalent)
        self.assertGreater(report.total_quarantined, 0)
        self.assertIn("IDENTITY_MISMATCH", report.error_code_histogram)
        self.assertIn("CURRENCY_MISMATCH", report.error_code_histogram)
        self.assertIn("TRUNCATED_EOF", report.error_code_histogram)

    def test_generate_synthetic_row_balances_all_statement_types(self) -> None:
        suite = SliceBenchSuite()
        payload = b"".join(suite.generate_synthetic_filing_row(i) for i in range(6))
        sig = suite.execute_chunks([payload], cut_mode="whole")
        self.assertEqual(len(sig.metric_tuples), 18)
        self.assertEqual(sig.anomaly_codes, ())

    def test_empty_payload_cut_equivalence(self) -> None:
        suite = SliceBenchSuite()
        report = suite.verify_cut_equivalence(b"", seed=1, random_trials=3)
        self.assertTrue(report.equivalent)
        self.assertEqual(report.metric_count, 0)

    def test_invalid_benchmark_arguments_rejected(self) -> None:
        suite = SliceBenchSuite()
        with self.assertRaises(ValueError):
            suite.run_throughput_benchmark(items=0)
        with self.assertRaises(ValueError):
            suite.run_throughput_benchmark(items=10, chunk_size=0)


if __name__ == "__main__":
    unittest.main()
