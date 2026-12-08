from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class FeederErrorCode(str, Enum):
    SESSION_EXISTS = "SESSION_EXISTS"
    SESSION_NOT_FOUND = "SESSION_NOT_FOUND"
    SESSION_CLOSED = "SESSION_CLOSED"
    MAX_SESSIONS_REACHED = "MAX_SESSIONS_REACHED"
    CHUNK_TOO_LARGE = "CHUNK_TOO_LARGE"
    BACKPRESSURE_QUEUE_FULL = "BACKPRESSURE_QUEUE_FULL"
    INVALID_SEQUENCE = "INVALID_SEQUENCE"


class SessionStatus(str, Enum):
    OPEN = "OPEN"
    DRAINING = "DRAINING"
    CLOSED = "CLOSED"
    INVALIDATED = "INVALIDATED"


class BackpressureState(str, Enum):
    NORMAL = "NORMAL"
    HIGH_WATER = "HIGH_WATER"
    SATURATED = "SATURATED"


class FeederError(Exception):
    def __init__(self, code: FeederErrorCode, message: str, filing_id: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.filing_id = filing_id

    def to_dict(self) -> dict[str, str]:
        return {
            "code": self.code.value,
            "message": self.message,
            "filing_id": self.filing_id,
        }


@dataclass(frozen=True)
class FeederConfig:
    max_queue_bytes: int = 65536
    max_chunk_bytes: int = 16384
    high_water_ratio: float = 0.75
    max_sessions: int = 128

    def validate(self) -> None:
        if self.max_queue_bytes <= 0:
            raise ValueError("max_queue_bytes must be positive")
        if self.max_chunk_bytes <= 0 or self.max_chunk_bytes > self.max_queue_bytes:
            raise ValueError("max_chunk_bytes must be in (0, max_queue_bytes]")
        if not (0.1 <= self.high_water_ratio <= 0.99):
            raise ValueError("high_water_ratio must be in [0.1, 0.99]")
        if self.max_sessions <= 0:
            raise ValueError("max_sessions must be positive")


@dataclass(frozen=True)
class ChunkEnvelope:
    filing_id: str
    seq_no: int
    payload: bytes
    eof: bool
    enqueued_at_ns: int
    byte_length: int


@dataclass
class FeederSnapshot:
    filing_id: str
    issuer: str
    fx_version: str
    status: SessionStatus
    queued_chunks: int
    queued_bytes: int
    total_enqueued_bytes: int
    total_drained_bytes: int
    rejected_chunks: int
    backpressure: BackpressureState
    next_seq_no: int
    eof_received: bool
    metadata: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "issuer": self.issuer,
            "fx_version": self.fx_version,
            "status": self.status.value,
            "queued_chunks": self.queued_chunks,
            "queued_bytes": self.queued_bytes,
            "total_enqueued_bytes": self.total_enqueued_bytes,
            "total_drained_bytes": self.total_drained_bytes,
            "rejected_chunks": self.rejected_chunks,
            "backpressure": self.backpressure.value,
            "next_seq_no": self.next_seq_no,
            "eof_received": self.eof_received,
            "metadata": dict(self.metadata),
        }
