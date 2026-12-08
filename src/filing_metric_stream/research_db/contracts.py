from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum


class DbErrorCode(str, Enum):
    OPTIMISTIC_LOCK_CONFLICT = "OPTIMISTIC_LOCK_CONFLICT"
    FX_VERSION_EXISTS = "FX_VERSION_EXISTS"
    FX_VERSION_NOT_FOUND = "FX_VERSION_NOT_FOUND"
    SESSION_EXISTS = "SESSION_EXISTS"
    SESSION_NOT_FOUND = "SESSION_NOT_FOUND"
    INVALID_FX_RULE = "INVALID_FX_RULE"


class ResearchDbError(Exception):
    def __init__(self, code: DbErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message

    def to_dict(self) -> dict[str, str]:
        return {"code": self.code.value, "message": self.message}


@dataclass(frozen=True)
class FxRuleVersion:
    version_id: str
    revision: int
    base_currency: str
    rates_to_base: dict[str, Decimal]
    scale_multipliers: dict[str, Decimal]
    identity_tolerance: Decimal = Decimal("0.01")
    is_active: bool = True
    created_at_ms: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "version_id": self.version_id,
            "revision": self.revision,
            "base_currency": self.base_currency,
            "rates_to_base": {k: str(v) for k, v in self.rates_to_base.items()},
            "scale_multipliers": {k: str(v) for k, v in self.scale_multipliers.items()},
            "identity_tolerance": str(self.identity_tolerance),
            "is_active": self.is_active,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True)
class FilingSessionRecord:
    filing_id: str
    issuer: str
    fx_version: str
    fx_revision: int
    status: str
    revision: int
    bytes_processed: int
    codepoints_processed: int
    rows_committed: int
    anomalies_count: int
    invalidation_reason: str = ""
    updated_at_ms: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "issuer": self.issuer,
            "fx_version": self.fx_version,
            "fx_revision": self.fx_revision,
            "status": self.status,
            "revision": self.revision,
            "bytes_processed": self.bytes_processed,
            "codepoints_processed": self.codepoints_processed,
            "rows_committed": self.rows_committed,
            "anomalies_count": self.anomalies_count,
            "invalidation_reason": self.invalidation_reason,
            "updated_at_ms": self.updated_at_ms,
        }


@dataclass(frozen=True)
class CommittedMetricRecord:
    filing_id: str
    row_seq: int
    period: str
    section: str
    metric_code: str
    raw_currency: str
    raw_scale: str
    raw_amount: Decimal
    normalized_currency: str
    normalized_amount: Decimal
    fx_version: str
    emit_mode: str = "buffered_row"

    @property
    def idempotency_key(self) -> str:
        return f"{self.filing_id}:{self.row_seq}:{self.metric_code}:{self.fx_version}"

    def to_dict(self) -> dict[str, object]:
        return {
            "idempotency_key": self.idempotency_key,
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "period": self.period,
            "section": self.section,
            "metric_code": self.metric_code,
            "raw_currency": self.raw_currency,
            "raw_scale": self.raw_scale,
            "raw_amount": str(self.raw_amount),
            "normalized_currency": self.normalized_currency,
            "normalized_amount": str(self.normalized_amount),
            "fx_version": self.fx_version,
            "emit_mode": self.emit_mode,
        }


@dataclass(frozen=True)
class MetricCommitResult:
    inserted_count: int
    duplicate_count: int
    idempotency_keys: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class QuarantinedAnomalyRecord:
    filing_id: str
    row_seq: int
    error_code: str
    detail: str
    raw_snippet: str
    byte_offset: int
    fx_version: str
    created_at_ms: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "error_code": self.error_code,
            "detail": self.detail,
            "raw_snippet": self.raw_snippet,
            "byte_offset": self.byte_offset,
            "fx_version": self.fx_version,
            "created_at_ms": self.created_at_ms,
        }
