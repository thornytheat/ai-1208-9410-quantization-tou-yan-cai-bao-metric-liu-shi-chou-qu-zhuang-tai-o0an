from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from filing_metric_stream.research_db.contracts import QuarantinedAnomalyRecord


class AnomalyErrorCode(str, Enum):
    INVALID_UTF8_SEQUENCE = "INVALID_UTF8_SEQUENCE"
    TRUNCATED_MULTIBYTE_EOF = "TRUNCATED_MULTIBYTE_EOF"
    TOKEN_BUFFER_OVERFLOW = "TOKEN_BUFFER_OVERFLOW"
    MALFORMED_TAG = "MALFORMED_TAG"
    UNTERMINATED_TAG_EOF = "UNTERMINATED_TAG_EOF"
    NESTING_LIMIT_EXCEEDED = "NESTING_LIMIT_EXCEEDED"
    UNCLOSED_TAG = "UNCLOSED_TAG"
    MISMATCHED_CLOSE_TAG = "MISMATCHED_CLOSE_TAG"
    TRUNCATED_EOF = "TRUNCATED_EOF"
    UNSUPPORTED_CURRENCY = "UNSUPPORTED_CURRENCY"
    UNSUPPORTED_SCALE = "UNSUPPORTED_SCALE"
    CURRENCY_MISMATCH = "CURRENCY_MISMATCH"
    INVALID_NUMERIC_VALUE = "INVALID_NUMERIC_VALUE"
    IDENTITY_MISMATCH = "IDENTITY_MISMATCH"
    STALE_FX_VERSION = "STALE_FX_VERSION"


class AnomalyCategory(str, Enum):
    ENCODING = "ENCODING"
    SYNTAX = "SYNTAX"
    UNIT_OR_CURRENCY = "UNIT_OR_CURRENCY"
    ACCOUNTING_IDENTITY = "ACCOUNTING_IDENTITY"
    VERSION_STALENESS = "VERSION_STALENESS"


class ResyncDirective(str, Enum):
    CONTINUE = "CONTINUE"
    SKIP_TO_NEXT_ROW = "SKIP_TO_NEXT_ROW"
    INVALIDATE_SESSION = "INVALIDATE_SESSION"


@dataclass(frozen=True)
class QuarantineConfig:
    max_entries_per_filing: int = 500
    max_snippet_chars: int = 240
    max_consecutive_syntax_errors: int = 25


@dataclass(frozen=True)
class QuarantineEntry:
    filing_id: str
    row_seq: int
    error_code: AnomalyErrorCode
    category: AnomalyCategory
    detail: str
    raw_snippet: str
    byte_offset: int
    fx_version: str
    directive: ResyncDirective

    def to_db_record(self) -> QuarantinedAnomalyRecord:
        return QuarantinedAnomalyRecord(
            filing_id=self.filing_id,
            row_seq=self.row_seq,
            error_code=self.error_code.value,
            detail=self.detail,
            raw_snippet=self.raw_snippet,
            byte_offset=self.byte_offset,
            fx_version=self.fx_version,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "error_code": self.error_code.value,
            "category": self.category.value,
            "detail": self.detail,
            "raw_snippet": self.raw_snippet,
            "byte_offset": self.byte_offset,
            "fx_version": self.fx_version,
            "directive": self.directive.value,
        }


@dataclass(frozen=True)
class QuarantineSummary:
    filing_id: str
    total_quarantined: int
    dropped_overflow: int
    resync_events: int
    session_invalidated: bool
    counts_by_code: dict[str, int] = field(default_factory=dict)
    counts_by_category: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "total_quarantined": self.total_quarantined,
            "dropped_overflow": self.dropped_overflow,
            "resync_events": self.resync_events,
            "session_invalidated": self.session_invalidated,
            "counts_by_code": dict(self.counts_by_code),
            "counts_by_category": dict(self.counts_by_category),
        }
