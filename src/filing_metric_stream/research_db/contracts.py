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
    exact_amount: Decimal | None = None
    scale_factor: Decimal | None = None
    fx_rate_applied: Decimal | None = None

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
            "exact_amount": str(self.exact_amount) if self.exact_amount is not None else None,
            "scale_factor": str(self.scale_factor) if self.scale_factor is not None else None,
            "fx_rate_applied": str(self.fx_rate_applied) if self.fx_rate_applied is not None else None,
        }


@dataclass(frozen=True)
class DisclosureEvidenceRecord:
    """A single disclosure basis (补充披露/附注依据) attached to a filing scope."""

    filing_id: str
    evidence_id: str
    period: str
    section: str
    metric_code: str = ""
    rule_name: str = ""
    source: str = ""
    title: str = ""
    amount_text: str = ""
    currency: str = ""
    scale: str = ""
    note: str = ""
    sheet_version: int = 0
    seq: int = 0
    created_at_ms: int = 0

    @property
    def scope_key(self) -> str:
        return f"{self.filing_id}|{self.period}|{self.section}"

    @property
    def evidence_version(self) -> int:
        # The sheet version in which this evidence batch became visible.
        return self.sheet_version

    def to_dict(self) -> dict[str, object]:
        return {
            "evidence_id": self.evidence_id,
            "filing_id": self.filing_id,
            "period": self.period,
            "section": self.section,
            "metric_code": self.metric_code,
            "code": self.metric_code,
            "rule_name": self.rule_name,
            "rule": self.rule_name,
            "source": self.source,
            "title": self.title,
            "amount_text": self.amount_text,
            "currency": self.currency,
            "scale": self.scale,
            "note": self.note,
            "scope_key": self.scope_key,
            "sheet_version": self.sheet_version,
            "evidence_version": self.evidence_version,
            "seq": self.seq,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True)
class SheetVersionRecord:
    filing_id: str
    version: int
    reason: str
    evidence_count: int
    created_at_ms: int

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "version": self.version,
            "sheet_version": self.version,
            "reason": self.reason,
            "evidence_count": self.evidence_count,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True)
class SheetPublicationRecord:
    id: int
    filing_id: str
    sheet_version: int
    publisher: str
    digest_sha256: str
    published_at_ms: int

    def to_dict(self) -> dict[str, object]:
        return {
            "id": self.id,
            "filing_id": self.filing_id,
            "sheet_version": self.sheet_version,
            "publisher": self.publisher,
            "digest_sha256": self.digest_sha256,
            "published_at_ms": self.published_at_ms,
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
