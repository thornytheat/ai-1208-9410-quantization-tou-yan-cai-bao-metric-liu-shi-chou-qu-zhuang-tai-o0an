from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import threading
import time

from .contracts import (
    BackpressureState,
    ChunkEnvelope,
    FeederConfig,
    FeederError,
    FeederErrorCode,
    FeederSnapshot,
    SessionStatus,
)


@dataclass
class _SessionQueue:
    filing_id: str
    issuer: str
    fx_version: str
    status: SessionStatus = SessionStatus.OPEN
    queue: deque[ChunkEnvelope] = field(default_factory=deque)
    queued_bytes: int = 0
    total_enqueued_bytes: int = 0
    total_drained_bytes: int = 0
    rejected_chunks: int = 0
    next_seq_no: int = 0
    eof_received: bool = False
    metadata: dict[str, str] = field(default_factory=dict)


class ReportFeeder:
    """Thread-safe multi-filing byte stream intake with bounded queues and backpressure."""

    def __init__(self, config: FeederConfig | None = None) -> None:
        self._config = config or FeederConfig()
        self._config.validate()
        self._lock = threading.RLock()
        self._sessions: dict[str, _SessionQueue] = {}
        self._global_backpressure_events = 0

    @property
    def config(self) -> FeederConfig:
        return self._config

    def open_session(
        self,
        filing_id: str,
        issuer: str,
        fx_version: str,
        metadata: dict[str, str] | None = None,
    ) -> FeederSnapshot:
        cleaned_id = filing_id.strip()
        if not cleaned_id:
            raise ValueError("filing_id must be non-empty")
        with self._lock:
            if cleaned_id in self._sessions:
                raise FeederError(
                    FeederErrorCode.SESSION_EXISTS,
                    f"Session already exists for filing {cleaned_id}",
                    cleaned_id,
                )
            active_count = sum(
                1 for sess in self._sessions.values() if sess.status != SessionStatus.CLOSED
            )
            if active_count >= self._config.max_sessions:
                raise FeederError(
                    FeederErrorCode.MAX_SESSIONS_REACHED,
                    f"Active session limit ({self._config.max_sessions}) reached",
                    cleaned_id,
                )
            session = _SessionQueue(
                filing_id=cleaned_id,
                issuer=issuer.strip() or "UNKNOWN",
                fx_version=fx_version.strip(),
                metadata=dict(metadata or {}),
            )
            self._sessions[cleaned_id] = session
            return self._snapshot_locked(session)

    def enqueue(
        self,
        filing_id: str,
        payload: bytes,
        eof: bool = False,
        expected_seq: int | None = None,
    ) -> ChunkEnvelope:
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("payload must be bytes")
        raw = bytes(payload)
        size = len(raw)
        with self._lock:
            session = self._get_session_locked(filing_id)
            if session.status in (SessionStatus.CLOSED, SessionStatus.INVALIDATED):
                session.rejected_chunks += 1
                raise FeederError(
                    FeederErrorCode.SESSION_CLOSED,
                    f"Session {filing_id} is {session.status.value} and cannot accept chunks",
                    filing_id,
                )
            if session.eof_received:
                session.rejected_chunks += 1
                raise FeederError(
                    FeederErrorCode.SESSION_CLOSED,
                    f"Session {filing_id} already received EOF",
                    filing_id,
                )
            if expected_seq is not None and expected_seq != session.next_seq_no:
                session.rejected_chunks += 1
                raise FeederError(
                    FeederErrorCode.INVALID_SEQUENCE,
                    f"Expected seq {session.next_seq_no}, got {expected_seq}",
                    filing_id,
                )
            if size > self._config.max_chunk_bytes:
                session.rejected_chunks += 1
                raise FeederError(
                    FeederErrorCode.CHUNK_TOO_LARGE,
                    f"Chunk size {size} exceeds max_chunk_bytes {self._config.max_chunk_bytes}",
                    filing_id,
                )
            if session.queued_bytes + size > self._config.max_queue_bytes:
                session.rejected_chunks += 1
                self._global_backpressure_events += 1
                raise FeederError(
                    FeederErrorCode.BACKPRESSURE_QUEUE_FULL,
                    (
                        f"Queue saturated for {filing_id}: "
                        f"{session.queued_bytes + size} > {self._config.max_queue_bytes}"
                    ),
                    filing_id,
                )

            envelope = ChunkEnvelope(
                filing_id=filing_id,
                seq_no=session.next_seq_no,
                payload=raw,
                eof=bool(eof),
                enqueued_at_ns=time.monotonic_ns(),
                byte_length=size,
            )
            session.queue.append(envelope)
            session.queued_bytes += size
            session.total_enqueued_bytes += size
            session.next_seq_no += 1
            if eof:
                session.eof_received = True
                session.status = SessionStatus.DRAINING
            return envelope

    def drain(self, filing_id: str, max_chunks: int = 32) -> list[ChunkEnvelope]:
        if max_chunks <= 0:
            raise ValueError("max_chunks must be positive")
        with self._lock:
            session = self._get_session_locked(filing_id)
            drained: list[ChunkEnvelope] = []
            while session.queue and len(drained) < max_chunks:
                item = session.queue.popleft()
                session.queued_bytes -= item.byte_length
                session.total_drained_bytes += item.byte_length
                drained.append(item)
            if session.eof_received and not session.queue and session.status != SessionStatus.INVALIDATED:
                session.status = SessionStatus.CLOSED
            return drained

    def drain_one(self, filing_id: str) -> ChunkEnvelope | None:
        items = self.drain(filing_id, max_chunks=1)
        return items[0] if items else None

    def invalidate_session(self, filing_id: str, reason: str = "") -> FeederSnapshot:
        with self._lock:
            session = self._get_session_locked(filing_id)
            session.status = SessionStatus.INVALIDATED
            session.queue.clear()
            session.queued_bytes = 0
            if reason:
                session.metadata["invalidation_reason"] = reason
            return self._snapshot_locked(session)

    def close_session(self, filing_id: str) -> FeederSnapshot:
        with self._lock:
            session = self._get_session_locked(filing_id)
            session.status = SessionStatus.CLOSED
            session.queue.clear()
            session.queued_bytes = 0
            return self._snapshot_locked(session)

    def get_snapshot(self, filing_id: str) -> FeederSnapshot:
        with self._lock:
            session = self._get_session_locked(filing_id)
            return self._snapshot_locked(session)

    def list_snapshots(self) -> list[FeederSnapshot]:
        with self._lock:
            return [self._snapshot_locked(sess) for sess in self._sessions.values()]

    def telemetry(self) -> dict[str, int]:
        with self._lock:
            total_queued_bytes = sum(s.queued_bytes for s in self._sessions.values())
            total_enqueued = sum(s.total_enqueued_bytes for s in self._sessions.values())
            total_drained = sum(s.total_drained_bytes for s in self._sessions.values())
            active_sessions = sum(
                1 for s in self._sessions.values() if s.status in (SessionStatus.OPEN, SessionStatus.DRAINING)
            )
            return {
                "total_sessions": len(self._sessions),
                "active_sessions": active_sessions,
                "total_queued_bytes": total_queued_bytes,
                "total_enqueued_bytes": total_enqueued,
                "total_drained_bytes": total_drained,
                "backpressure_events": self._global_backpressure_events,
            }

    def _get_session_locked(self, filing_id: str) -> _SessionQueue:
        session = self._sessions.get(filing_id)
        if session is None:
            raise FeederError(
                FeederErrorCode.SESSION_NOT_FOUND,
                f"Unknown filing session: {filing_id}",
                filing_id,
            )
        return session

    def _compute_backpressure(self, queued_bytes: int) -> BackpressureState:
        if queued_bytes >= self._config.max_queue_bytes:
            return BackpressureState.SATURATED
        high_mark = int(self._config.max_queue_bytes * self._config.high_water_ratio)
        if queued_bytes >= high_mark:
            return BackpressureState.HIGH_WATER
        return BackpressureState.NORMAL

    def _snapshot_locked(self, session: _SessionQueue) -> FeederSnapshot:
        return FeederSnapshot(
            filing_id=session.filing_id,
            issuer=session.issuer,
            fx_version=session.fx_version,
            status=session.status,
            queued_chunks=len(session.queue),
            queued_bytes=session.queued_bytes,
            total_enqueued_bytes=session.total_enqueued_bytes,
            total_drained_bytes=session.total_drained_bytes,
            rejected_chunks=session.rejected_chunks,
            backpressure=self._compute_backpressure(session.queued_bytes),
            next_seq_no=session.next_seq_no,
            eof_received=session.eof_received,
            metadata=dict(session.metadata),
        )
