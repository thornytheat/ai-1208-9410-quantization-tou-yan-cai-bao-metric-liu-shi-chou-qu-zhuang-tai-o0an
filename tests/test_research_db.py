from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from filing_metric_stream.research_db import (
    CommittedMetricRecord,
    DbErrorCode,
    QuarantinedAnomalyRecord,
    ResearchDatabase,
    ResearchDbError,
)


class TestResearchDb(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_rdb_")
        self.db = ResearchDatabase(Path(self._tmp.name) / "research.db")

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_sqlite_wal_mode_and_default_fx_version_bootstrapped(self) -> None:
        self.assertEqual(self.db.journal_mode(), "wal")
        active = self.db.get_active_fx_version()
        self.assertEqual(active.version_id, "fx-2025Q4-v1")
        self.assertEqual(active.revision, 1)
        self.assertEqual(active.rates_to_base["USD"], Decimal("7.245000"))

    def test_publish_fx_version_optimistic_lock_conflict(self) -> None:
        v2 = self.db.publish_fx_version(
            version_id="fx-2025Q4-v2",
            base_currency="CNY",
            rates_to_base={"CNY": Decimal("1"), "USD": Decimal("7.30"), "HKD": Decimal("0.94")},
            expected_active_revision=1,
        )
        self.assertEqual(v2.revision, 2)
        self.assertEqual(self.db.get_active_fx_version().version_id, "fx-2025Q4-v2")

        with self.assertRaises(ResearchDbError) as ctx:
            self.db.publish_fx_version(
                version_id="fx-2025Q4-v3",
                base_currency="CNY",
                rates_to_base={"CNY": Decimal("1"), "USD": Decimal("7.31")},
                expected_active_revision=1,
            )
        self.assertEqual(ctx.exception.code, DbErrorCode.OPTIMISTIC_LOCK_CONFLICT)

    def test_idempotent_metric_commit_prevents_duplicates(self) -> None:
        self.db.create_filing_session("F-IDEM", "IssuerA")
        rec = CommittedMetricRecord(
            filing_id="F-IDEM",
            row_seq=1,
            period="2025Q4",
            section="balance_sheet",
            metric_code="ASSETS",
            raw_currency="CNY",
            raw_scale="million",
            raw_amount=Decimal("100.00"),
            normalized_currency="CNY",
            normalized_amount=Decimal("100000000.00"),
            fx_version="fx-2025Q4-v1",
        )
        first = self.db.commit_metrics([rec])
        second = self.db.commit_metrics([rec])
        self.assertEqual(first.inserted_count, 1)
        self.assertEqual(first.duplicate_count, 0)
        self.assertEqual(second.inserted_count, 0)
        self.assertEqual(second.duplicate_count, 1)
        self.assertEqual(len(self.db.list_metrics("F-IDEM")), 1)

    def test_session_checkpoint_optimistic_lock(self) -> None:
        sess = self.db.create_filing_session("F-CHK", "IssuerB")
        updated = self.db.update_session_checkpoint(
            filing_id="F-CHK",
            expected_revision=sess.revision,
            bytes_processed=128,
            codepoints_processed=100,
            rows_committed_delta=2,
        )
        self.assertEqual(updated.revision, 2)
        self.assertEqual(updated.bytes_processed, 128)
        self.assertEqual(updated.rows_committed, 2)

        with self.assertRaises(ResearchDbError) as ctx:
            self.db.update_session_checkpoint(
                filing_id="F-CHK",
                expected_revision=1,
                bytes_processed=256,
                codepoints_processed=200,
            )
        self.assertEqual(ctx.exception.code, DbErrorCode.OPTIMISTIC_LOCK_CONFLICT)

    def test_invalidate_stale_sessions_only_affects_active_old_version(self) -> None:
        self.db.create_filing_session("F-OLD-ACTIVE", "Issuer1")
        s_done = self.db.create_filing_session("F-OLD-DONE", "Issuer2")
        self.db.update_session_checkpoint("F-OLD-DONE", s_done.revision, 10, 10, status="COMPLETED")

        self.db.publish_fx_version(
            version_id="fx-v2",
            base_currency="CNY",
            rates_to_base={"CNY": Decimal("1"), "USD": Decimal("7.29")},
        )
        self.db.create_filing_session("F-NEW-ACTIVE", "Issuer3")

        stale = self.db.invalidate_stale_sessions("fx-v2", reason="Restated FX")
        self.assertEqual(stale, ["F-OLD-ACTIVE"])
        self.assertEqual(self.db.get_filing_session("F-OLD-ACTIVE").status, "INVALIDATED")
        self.assertEqual(self.db.get_filing_session("F-OLD-DONE").status, "COMPLETED")
        self.assertEqual(self.db.get_filing_session("F-NEW-ACTIVE").status, "ACTIVE")

    def test_record_and_list_quarantined_anomalies(self) -> None:
        self.db.create_filing_session("F-ANOM", "IssuerC")
        count = self.db.record_anomalies(
            [
                QuarantinedAnomalyRecord(
                    filing_id="F-ANOM",
                    row_seq=4,
                    error_code="IDENTITY_MISMATCH",
                    detail="Delta 50.00 > 0.01",
                    raw_snippet="row_seq=4",
                    byte_offset=320,
                    fx_version="fx-2025Q4-v1",
                )
            ]
        )
        self.assertEqual(count, 1)
        anomalies = self.db.list_anomalies("F-ANOM")
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].error_code, "IDENTITY_MISMATCH")

    def test_invalid_fx_rule_rejected(self) -> None:
        with self.assertRaises(ResearchDbError) as ctx:
            self.db.publish_fx_version(
                version_id="fx-bad",
                base_currency="CNY",
                rates_to_base={"CNY": Decimal("1"), "USD": Decimal("-1")},
            )
        self.assertEqual(ctx.exception.code, DbErrorCode.INVALID_FX_RULE)


if __name__ == "__main__":
    unittest.main()
