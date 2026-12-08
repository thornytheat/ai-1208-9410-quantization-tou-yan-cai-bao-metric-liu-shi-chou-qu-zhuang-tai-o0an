from __future__ import annotations

import unittest

from filing_metric_stream.anomalous_rows import (
    AnomalousRowsBay,
    AnomalyCategory,
    AnomalyErrorCode,
    QuarantineConfig,
    ResyncDirective,
)


class TestAnomalousRows(unittest.TestCase):
    def test_quarantine_classifies_identity_and_currency_anomalies(self) -> None:
        bay = AnomalousRowsBay()
        e1 = bay.quarantine(
            filing_id="F-A1",
            row_seq=1,
            error_code=AnomalyErrorCode.IDENTITY_MISMATCH,
            detail="Assets != Liabilities + Equity",
            raw_snippet="row_seq=1",
            byte_offset=42,
            fx_version="fx-v1",
        )
        e2 = bay.quarantine(
            filing_id="F-A1",
            row_seq=2,
            error_code=AnomalyErrorCode.CURRENCY_MISMATCH,
            detail="$ on CNY metric",
            raw_snippet="$100",
            byte_offset=99,
            fx_version="fx-v1",
        )
        self.assertEqual(e1.category, AnomalyCategory.ACCOUNTING_IDENTITY)
        self.assertEqual(e2.category, AnomalyCategory.UNIT_OR_CURRENCY)
        self.assertEqual(e1.directive, ResyncDirective.CONTINUE)

        summary = bay.get_summary("F-A1")
        self.assertEqual(summary.total_quarantined, 2)
        self.assertEqual(summary.counts_by_code["IDENTITY_MISMATCH"], 1)
        self.assertEqual(summary.counts_by_code["CURRENCY_MISMATCH"], 1)

    def test_syntax_error_triggers_resync_and_recovers_on_mark_resynced(self) -> None:
        bay = AnomalousRowsBay()
        entry = bay.quarantine(
            filing_id="F-RESYNC",
            row_seq=3,
            error_code=AnomalyErrorCode.UNCLOSED_TAG,
            detail="Unclosed metric before </table_row>",
        )
        self.assertEqual(entry.directive, ResyncDirective.SKIP_TO_NEXT_ROW)
        self.assertTrue(bay.is_seeking_resync("F-RESYNC"))

        was_seeking = bay.mark_resynced("F-RESYNC")
        self.assertTrue(was_seeking)
        self.assertFalse(bay.is_seeking_resync("F-RESYNC"))
        self.assertEqual(bay.get_summary("F-RESYNC").resync_events, 1)

    def test_stale_fx_version_marks_session_invalidated(self) -> None:
        bay = AnomalousRowsBay()
        entry = bay.quarantine(
            filing_id="F-STALE",
            row_seq=5,
            error_code=AnomalyErrorCode.STALE_FX_VERSION,
            detail="FX version superseded",
            fx_version="fx-v1",
        )
        self.assertEqual(entry.directive, ResyncDirective.INVALIDATE_SESSION)
        self.assertTrue(bay.is_invalidated("F-STALE"))
        self.assertTrue(bay.get_summary("F-STALE").session_invalidated)

    def test_consecutive_syntax_errors_escalate_to_invalidation(self) -> None:
        bay = AnomalousRowsBay(QuarantineConfig(max_consecutive_syntax_errors=3))
        bay.quarantine("F-FLOOD", 1, AnomalyErrorCode.MALFORMED_TAG, "err1")
        bay.quarantine("F-FLOOD", 1, AnomalyErrorCode.MALFORMED_TAG, "err2")
        self.assertFalse(bay.is_invalidated("F-FLOOD"))
        e3 = bay.quarantine("F-FLOOD", 1, AnomalyErrorCode.MALFORMED_TAG, "err3")
        self.assertEqual(e3.directive, ResyncDirective.INVALIDATE_SESSION)
        self.assertTrue(bay.is_invalidated("F-FLOOD"))

    def test_healthy_row_resets_consecutive_syntax_counter(self) -> None:
        bay = AnomalousRowsBay(QuarantineConfig(max_consecutive_syntax_errors=3))
        bay.quarantine("F-OK", 1, AnomalyErrorCode.MALFORMED_TAG, "err1")
        bay.quarantine("F-OK", 1, AnomalyErrorCode.MALFORMED_TAG, "err2")
        bay.mark_healthy_row("F-OK")
        bay.quarantine("F-OK", 2, AnomalyErrorCode.MALFORMED_TAG, "err3")
        self.assertFalse(bay.is_invalidated("F-OK"))

    def test_bounded_retention_tracks_dropped_overflow_and_clips_snippets(self) -> None:
        bay = AnomalousRowsBay(QuarantineConfig(max_entries_per_filing=2, max_snippet_chars=10))
        for i in range(5):
            bay.quarantine("F-CAP", i, AnomalyErrorCode.TRUNCATED_EOF, "eof", raw_snippet="0123456789ABCDEF")
        entries = bay.get_entries("F-CAP")
        self.assertEqual(len(entries), 2)
        self.assertEqual(len(entries[0].raw_snippet), 10)
        summary = bay.get_summary("F-CAP")
        self.assertEqual(summary.total_quarantined, 5)
        self.assertEqual(summary.dropped_overflow, 3)

    def test_to_db_record_and_global_counts_aggregation(self) -> None:
        bay = AnomalousRowsBay()
        e1 = bay.quarantine("F-1", 1, AnomalyErrorCode.NESTING_LIMIT_EXCEEDED, "deep", byte_offset=12, fx_version="v1")
        bay.quarantine("F-2", 2, AnomalyErrorCode.NESTING_LIMIT_EXCEEDED, "deep", byte_offset=24, fx_version="v1")
        rec = e1.to_db_record()
        self.assertEqual(rec.error_code, "NESTING_LIMIT_EXCEEDED")
        self.assertEqual(rec.byte_offset, 12)
        self.assertEqual(bay.global_counts_by_code()["NESTING_LIMIT_EXCEEDED"], 2)
        bay.clear_filing("F-1")
        self.assertEqual(bay.global_counts_by_code()["NESTING_LIMIT_EXCEEDED"], 1)


if __name__ == "__main__":
    unittest.main()
