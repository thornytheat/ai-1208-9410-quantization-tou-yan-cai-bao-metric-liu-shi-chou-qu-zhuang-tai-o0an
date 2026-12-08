from __future__ import annotations

import threading
import unittest

from filing_metric_stream.report_feeder import (
    BackpressureState,
    FeederConfig,
    FeederError,
    FeederErrorCode,
    ReportFeeder,
    SessionStatus,
)


class TestReportFeeder(unittest.TestCase):
    def test_open_enqueue_and_drain_fifo_order(self) -> None:
        feeder = ReportFeeder(FeederConfig(max_queue_bytes=1024, max_chunk_bytes=256))
        snap = feeder.open_session("F-001", "IssuerA", "fx-v1")
        self.assertEqual(snap.status, SessionStatus.OPEN)

        e0 = feeder.enqueue("F-001", b"chunk-0")
        e1 = feeder.enqueue("F-001", b"chunk-1", eof=True)
        self.assertEqual(e0.seq_no, 0)
        self.assertEqual(e1.seq_no, 1)

        drained = feeder.drain("F-001", max_chunks=10)
        self.assertEqual([d.payload for d in drained], [b"chunk-0", b"chunk-1"])
        after = feeder.get_snapshot("F-001")
        self.assertEqual(after.status, SessionStatus.CLOSED)
        self.assertEqual(after.queued_bytes, 0)
        self.assertEqual(after.total_drained_bytes, 14)

    def test_backpressure_queue_full_and_recovery_after_drain(self) -> None:
        feeder = ReportFeeder(FeederConfig(max_queue_bytes=20, max_chunk_bytes=15, high_water_ratio=0.5))
        feeder.open_session("F-BP", "IssuerB", "fx-v1")
        feeder.enqueue("F-BP", b"0123456789")
        self.assertEqual(feeder.get_snapshot("F-BP").backpressure, BackpressureState.HIGH_WATER)

        feeder.enqueue("F-BP", b"0123456789")
        self.assertEqual(feeder.get_snapshot("F-BP").backpressure, BackpressureState.SATURATED)

        with self.assertRaises(FeederError) as ctx:
            feeder.enqueue("F-BP", b"X")
        self.assertEqual(ctx.exception.code, FeederErrorCode.BACKPRESSURE_QUEUE_FULL)
        self.assertEqual(feeder.telemetry()["backpressure_events"], 1)

        item = feeder.drain_one("F-BP")
        self.assertIsNotNone(item)
        feeder.enqueue("F-BP", b"abc")
        self.assertEqual(feeder.get_snapshot("F-BP").queued_bytes, 13)

    def test_chunk_too_large_rejected(self) -> None:
        feeder = ReportFeeder(FeederConfig(max_queue_bytes=100, max_chunk_bytes=10))
        feeder.open_session("F-BIG", "IssuerC", "fx-v1")
        with self.assertRaises(FeederError) as ctx:
            feeder.enqueue("F-BIG", b"01234567890")
        self.assertEqual(ctx.exception.code, FeederErrorCode.CHUNK_TOO_LARGE)
        self.assertEqual(feeder.get_snapshot("F-BIG").rejected_chunks, 1)

    def test_sequence_enforcement_and_post_eof_rejection(self) -> None:
        feeder = ReportFeeder()
        feeder.open_session("F-SEQ", "IssuerD", "fx-v1")
        feeder.enqueue("F-SEQ", b"a", expected_seq=0)
        with self.assertRaises(FeederError) as ctx:
            feeder.enqueue("F-SEQ", b"b", expected_seq=5)
        self.assertEqual(ctx.exception.code, FeederErrorCode.INVALID_SEQUENCE)

        feeder.enqueue("F-SEQ", b"b", eof=True, expected_seq=1)
        with self.assertRaises(FeederError) as ctx2:
            feeder.enqueue("F-SEQ", b"c")
        self.assertEqual(ctx2.exception.code, FeederErrorCode.SESSION_CLOSED)

    def test_session_invalidation_clears_queue_and_blocks_writes(self) -> None:
        feeder = ReportFeeder()
        feeder.open_session("F-INV", "IssuerE", "fx-v1")
        feeder.enqueue("F-INV", b"pending")
        snap = feeder.invalidate_session("F-INV", reason="FX version superseded")
        self.assertEqual(snap.status, SessionStatus.INVALIDATED)
        self.assertEqual(snap.queued_bytes, 0)
        self.assertEqual(snap.metadata["invalidation_reason"], "FX version superseded")

        with self.assertRaises(FeederError) as ctx:
            feeder.enqueue("F-INV", b"more")
        self.assertEqual(ctx.exception.code, FeederErrorCode.SESSION_CLOSED)

    def test_max_sessions_limit_and_duplicate_session_error(self) -> None:
        feeder = ReportFeeder(FeederConfig(max_sessions=2))
        feeder.open_session("S1", "A", "fx-v1")
        with self.assertRaises(FeederError) as dup:
            feeder.open_session("S1", "A", "fx-v1")
        self.assertEqual(dup.exception.code, FeederErrorCode.SESSION_EXISTS)

        feeder.open_session("S2", "B", "fx-v1")
        with self.assertRaises(FeederError) as lim:
            feeder.open_session("S3", "C", "fx-v1")
        self.assertEqual(lim.exception.code, FeederErrorCode.MAX_SESSIONS_REACHED)

        feeder.close_session("S1")
        feeder.open_session("S3", "C", "fx-v1")
        self.assertEqual(len(feeder.list_snapshots()), 3)

    def test_concurrent_multi_session_enqueue_drain(self) -> None:
        feeder = ReportFeeder(FeederConfig(max_queue_bytes=4096, max_chunk_bytes=512))
        errors: list[Exception] = []

        def worker(idx: int) -> None:
            fid = f"CONC-{idx}"
            try:
                feeder.open_session(fid, f"Issuer-{idx}", "fx-v1")
                for step in range(20):
                    feeder.enqueue(fid, f"p-{step}".encode("utf-8"), eof=(step == 19))
                collected = feeder.drain(fid, max_chunks=25)
                if len(collected) != 20:
                    raise AssertionError(f"Expected 20 chunks, got {len(collected)}")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(feeder.telemetry()["total_sessions"], 6)


if __name__ == "__main__":
    unittest.main()
