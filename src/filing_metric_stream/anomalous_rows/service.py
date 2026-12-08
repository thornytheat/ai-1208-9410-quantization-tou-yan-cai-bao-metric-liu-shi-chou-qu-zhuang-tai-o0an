from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
import threading

from .contracts import (
    AnomalyCategory,
    AnomalyErrorCode,
    QuarantineConfig,
    QuarantineEntry,
    QuarantineSummary,
    ResyncDirective,
)

_CATEGORY_MAP: dict[AnomalyErrorCode, AnomalyCategory] = {
    AnomalyErrorCode.INVALID_UTF8_SEQUENCE: AnomalyCategory.ENCODING,
    AnomalyErrorCode.TRUNCATED_MULTIBYTE_EOF: AnomalyCategory.ENCODING,
    AnomalyErrorCode.TOKEN_BUFFER_OVERFLOW: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.MALFORMED_TAG: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.UNTERMINATED_TAG_EOF: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.NESTING_LIMIT_EXCEEDED: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.UNCLOSED_TAG: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.MISMATCHED_CLOSE_TAG: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.TRUNCATED_EOF: AnomalyCategory.SYNTAX,
    AnomalyErrorCode.UNSUPPORTED_CURRENCY: AnomalyCategory.UNIT_OR_CURRENCY,
    AnomalyErrorCode.UNSUPPORTED_SCALE: AnomalyCategory.UNIT_OR_CURRENCY,
    AnomalyErrorCode.CURRENCY_MISMATCH: AnomalyCategory.UNIT_OR_CURRENCY,
    AnomalyErrorCode.INVALID_NUMERIC_VALUE: AnomalyCategory.UNIT_OR_CURRENCY,
    AnomalyErrorCode.IDENTITY_MISMATCH: AnomalyCategory.ACCOUNTING_IDENTITY,
    AnomalyErrorCode.STALE_FX_VERSION: AnomalyCategory.VERSION_STALENESS,
}

_DIRECTIVE_MAP: dict[AnomalyErrorCode, ResyncDirective] = {
    AnomalyErrorCode.INVALID_UTF8_SEQUENCE: ResyncDirective.CONTINUE,
    AnomalyErrorCode.TRUNCATED_MULTIBYTE_EOF: ResyncDirective.CONTINUE,
    AnomalyErrorCode.TOKEN_BUFFER_OVERFLOW: ResyncDirective.SKIP_TO_NEXT_ROW,
    AnomalyErrorCode.MALFORMED_TAG: ResyncDirective.SKIP_TO_NEXT_ROW,
    AnomalyErrorCode.UNTERMINATED_TAG_EOF: ResyncDirective.CONTINUE,
    AnomalyErrorCode.NESTING_LIMIT_EXCEEDED: ResyncDirective.SKIP_TO_NEXT_ROW,
    AnomalyErrorCode.UNCLOSED_TAG: ResyncDirective.SKIP_TO_NEXT_ROW,
    AnomalyErrorCode.MISMATCHED_CLOSE_TAG: ResyncDirective.SKIP_TO_NEXT_ROW,
    AnomalyErrorCode.TRUNCATED_EOF: ResyncDirective.CONTINUE,
    AnomalyErrorCode.UNSUPPORTED_CURRENCY: ResyncDirective.CONTINUE,
    AnomalyErrorCode.UNSUPPORTED_SCALE: ResyncDirective.CONTINUE,
    AnomalyErrorCode.CURRENCY_MISMATCH: ResyncDirective.CONTINUE,
    AnomalyErrorCode.INVALID_NUMERIC_VALUE: ResyncDirective.CONTINUE,
    AnomalyErrorCode.IDENTITY_MISMATCH: ResyncDirective.CONTINUE,
    AnomalyErrorCode.STALE_FX_VERSION: ResyncDirective.INVALIDATE_SESSION,
}


@dataclass
class _FilingQuarantineState:
    entries: list[QuarantineEntry] = field(default_factory=list)
    total_quarantined: int = 0
    dropped_overflow: int = 0
    resync_events: int = 0
    seeking_resync: bool = False
    consecutive_syntax_errors: int = 0
    session_invalidated: bool = False
    code_counts: Counter[str] = field(default_factory=Counter)
    category_counts: Counter[str] = field(default_factory=Counter)


class AnomalousRowsBay:
    """Quarantine bay and resync coordinator for malformed, inconsistent, or stale rows."""

    def __init__(self, config: QuarantineConfig | None = None) -> None:
        self._config = config or QuarantineConfig()
        self._lock = threading.RLock()
        self._by_filing: dict[str, _FilingQuarantineState] = defaultdict(_FilingQuarantineState)

    def quarantine(
        self,
        filing_id: str,
        row_seq: int,
        error_code: AnomalyErrorCode,
        detail: str,
        raw_snippet: str = "",
        byte_offset: int = 0,
        fx_version: str = "",
    ) -> QuarantineEntry:
        category = _CATEGORY_MAP[error_code]
        directive = _DIRECTIVE_MAP[error_code]
        clipped = raw_snippet[: self._config.max_snippet_chars]

        with self._lock:
            state = self._by_filing[filing_id]
            if category == AnomalyCategory.SYNTAX:
                state.consecutive_syntax_errors += 1
                if state.consecutive_syntax_errors >= self._config.max_consecutive_syntax_errors:
                    directive = ResyncDirective.INVALIDATE_SESSION
            else:
                state.consecutive_syntax_errors = 0

            if directive == ResyncDirective.SKIP_TO_NEXT_ROW:
                state.seeking_resync = True
                state.resync_events += 1
            elif directive == ResyncDirective.INVALIDATE_SESSION:
                state.session_invalidated = True

            entry = QuarantineEntry(
                filing_id=filing_id,
                row_seq=row_seq,
                error_code=error_code,
                category=category,
                detail=detail,
                raw_snippet=clipped,
                byte_offset=byte_offset,
                fx_version=fx_version,
                directive=directive,
            )
            state.total_quarantined += 1
            state.code_counts[error_code.value] += 1
            state.category_counts[category.value] += 1
            if len(state.entries) < self._config.max_entries_per_filing:
                state.entries.append(entry)
            else:
                state.dropped_overflow += 1
            return entry

    def mark_resynced(self, filing_id: str) -> bool:
        with self._lock:
            state = self._by_filing[filing_id]
            was_seeking = state.seeking_resync
            state.seeking_resync = False
            state.consecutive_syntax_errors = 0
            return was_seeking

    def mark_healthy_row(self, filing_id: str) -> None:
        with self._lock:
            state = self._by_filing[filing_id]
            state.consecutive_syntax_errors = 0
            state.seeking_resync = False

    def is_seeking_resync(self, filing_id: str) -> bool:
        with self._lock:
            return self._by_filing[filing_id].seeking_resync

    def is_invalidated(self, filing_id: str) -> bool:
        with self._lock:
            return self._by_filing[filing_id].session_invalidated

    def get_entries(self, filing_id: str) -> list[QuarantineEntry]:
        with self._lock:
            return list(self._by_filing[filing_id].entries)

    def get_summary(self, filing_id: str) -> QuarantineSummary:
        with self._lock:
            state = self._by_filing[filing_id]
            return QuarantineSummary(
                filing_id=filing_id,
                total_quarantined=state.total_quarantined,
                dropped_overflow=state.dropped_overflow,
                resync_events=state.resync_events,
                session_invalidated=state.session_invalidated,
                counts_by_code=dict(state.code_counts),
                counts_by_category=dict(state.category_counts),
            )

    def global_counts_by_code(self) -> dict[str, int]:
        with self._lock:
            totals: Counter[str] = Counter()
            for state in self._by_filing.values():
                totals.update(state.code_counts)
            return dict(totals)

    def clear_filing(self, filing_id: str) -> None:
        with self._lock:
            self._by_filing.pop(filing_id, None)
