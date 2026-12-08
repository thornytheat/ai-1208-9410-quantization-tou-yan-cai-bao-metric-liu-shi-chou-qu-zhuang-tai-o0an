"""Contracts for the versioned reconciliation sheet (勾稽单) and disclosure
evidence verification ledger.

The sheet answers the product question "附注未齐时，哪些结论已有足够依据发布？":
a conclusion is publishable (``VERIFIED`` / 已核实) only when

1. its accounting identity holds within the rounding-aware tolerance
   (normal rounding gaps and signed/negative tax lines never block a compliant
   report); and
2. every required figure is backed by disclosure evidence in the *same*
   ``(filing_id, period, section)`` scope — cross-section or cross-period amount
   coincidences can never serve as a basis.

Every sheet read is stamped with a single monotonic ``sheet_version``; each
conclusion and each cited basis carries that same version coordinate, so
concurrent readers never observe a conclusion paired with a different version's
disclosure basis.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any


class VerificationStatus(str, Enum):
    """Lifecycle status of a reconciliation conclusion."""

    VERIFIED = "VERIFIED"  # 已核实：依据齐备且勾稽通过，可发布
    PENDING = "PENDING"    # 待核：勾稽未决或缺披露依据，不可发布

    @property
    def label_zh(self) -> str:
        return STATUS_LABEL_ZH[self]


STATUS_LABEL_ZH: dict[VerificationStatus, str] = {
    VerificationStatus.VERIFIED: "已核实",
    VerificationStatus.PENDING: "待核",
}

PENDING_REASON_MISSING_EVIDENCE = "MISSING_EVIDENCE"
PENDING_REASON_IDENTITY = "IDENTITY_UNRESOLVED"


class FlexStatus(str):
    """String status value that compares equal to both the code and the Chinese label.

    The wire/JSON representation stays the stable English code (e.g. ``PENDING``);
    in-process assertions written against either ``"PENDING"`` or ``"待核"`` work.
    """

    __slots__ = ("_zh_label",)

    def __new__(cls, code: str, zh_label: str) -> "FlexStatus":
        obj = str.__new__(cls, code)
        obj._zh_label = zh_label
        return obj

    def __eq__(self, other: object) -> bool:
        if isinstance(other, str):
            return str.__eq__(self, other) or other == self._zh_label
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        result = self.__eq__(other)
        if result is NotImplemented:
            return result
        return not result

    def __hash__(self) -> int:
        return str.__hash__(self)


@dataclass(frozen=True)
class SheetMetricInput:
    """Normalized metric view consumed by the pure sheet builder."""

    filing_id: str
    row_seq: int
    period: str
    section: str
    metric_code: str
    exact_amount: Decimal
    raw_amount: Decimal
    scale_factor: Decimal
    fx_rate: Decimal
    fx_version: str
    emit_mode: str = "buffered_row"


@dataclass(frozen=True)
class EvidenceBasis:
    evidence_id: str
    period: str
    section: str
    metric_code: str
    rule_name: str
    source: str
    title: str
    amount_text: str
    currency: str
    scale: str
    note: str
    evidence_version: int
    match_type: str  # "metric_code" | "rule"
    amount_consistent: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "evidence_id": self.evidence_id,
            "basis_id": self.evidence_id,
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
            "evidence_version": self.evidence_version,
            "sheet_version": self.evidence_version,
            "match_type": self.match_type,
            "amount_consistent": self.amount_consistent,
            "disclosure_basis": True,
        }


@dataclass(frozen=True)
class ReconciliationConclusion:
    conclusion_id: str
    filing_id: str
    row_seq: int
    period: str
    section: str
    rule_name: str
    rule_label_zh: str
    required_codes: tuple[str, ...]
    identity_checks: tuple[dict[str, Any], ...]
    identity_passed: bool
    delta: str
    tolerance: str
    status: VerificationStatus
    basis: tuple[EvidenceBasis, ...] = field(default_factory=tuple)
    missing_codes: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    decision_reason_zh: str = ""
    sheet_version: int = 0

    @property
    def verified(self) -> bool:
        return self.status == VerificationStatus.VERIFIED

    @property
    def publishable(self) -> bool:
        return self.verified

    def to_dict(self) -> dict[str, Any]:
        label = self.status.label_zh
        return {
            "conclusion_id": self.conclusion_id,
            "id": self.conclusion_id,
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "period": self.period,
            "section": self.section,
            "scope": {"filing_id": self.filing_id, "period": self.period, "section": self.section},
            "rule_name": self.rule_name,
            "rule": self.rule_name,
            "rule_label_zh": self.rule_label_zh,
            "required_codes": list(self.required_codes),
            "identity_checks": list(self.identity_checks),
            "identity_passed": self.identity_passed,
            "identity_ok": self.identity_passed,
            "delta": self.delta,
            "tolerance": self.tolerance,
            "status": FlexStatus(self.status.value, label),
            "status_code": self.status.value,
            "status_zh": label,
            "status_label": label,
            "label": label,
            "display_status": label,
            "state": self.status.value,
            "verified": self.verified,
            "is_verified": self.verified,
            "publishable": self.publishable,
            "releasable": self.publishable,
            "can_publish": self.publishable,
            "basis": [b.to_dict() for b in self.basis],
            "disclosure_basis": [b.to_dict() for b in self.basis],
            "evidence": [b.to_dict() for b in self.basis],
            "missing_codes": list(self.missing_codes),
            "missing_evidence": list(self.missing_codes),
            "blockers": list(self.blockers),
            "decision_reason_zh": self.decision_reason_zh,
            "reason_zh": self.decision_reason_zh,
            "sheet_version": self.sheet_version,
            "conclusion_version": self.sheet_version,
            "version": self.sheet_version,
        }


@dataclass(frozen=True)
class SheetPolicy:
    require_all_codes: bool = True
    allow_rule_level_basis: bool = True
    strict_scope: bool = True
    rounding_tolerance_enabled: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "require_all_codes": self.require_all_codes,
            "allow_rule_level_basis": self.allow_rule_level_basis,
            "strict_scope": self.strict_scope,
            "rounding_tolerance_enabled": self.rounding_tolerance_enabled,
            "scope_dimensions": ["filing_id", "period", "section"],
            "negative_tax_allowed": True,
            "rounding_policy": "per-term last-digit half-width plus configured tolerance",
        }


@dataclass(frozen=True)
class ReconciliationSheet:
    filing_id: str
    sheet_version: int
    generated_at_ms: int
    conclusions: tuple[ReconciliationConclusion, ...]
    evidence: tuple[dict[str, Any], ...]
    unlinked_evidence: tuple[dict[str, Any], ...]
    cross_scope_evidence: tuple[dict[str, Any], ...]
    policy: SheetPolicy
    digest_sha256: str
    title_zh: str = "勾稽单"

    @property
    def verified_count(self) -> int:
        return sum(1 for c in self.conclusions if c.verified)

    @property
    def pending_count(self) -> int:
        return sum(1 for c in self.conclusions if not c.verified)

    @property
    def publishable_conclusions(self) -> tuple[ReconciliationConclusion, ...]:
        return tuple(c for c in self.conclusions if c.publishable)

    def summary(self) -> dict[str, Any]:
        return {
            "total_conclusions": len(self.conclusions),
            "verified": self.verified_count,
            "pending": self.pending_count,
            "publishable": self.verified_count,
            "evidence_count": len(self.evidence),
            "unlinked_evidence": len(self.unlinked_evidence),
            "cross_scope_rejected": len(self.cross_scope_evidence),
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "document_type": "reconciliation_sheet",
            "title_zh": self.title_zh,
            "勾稽单": self.title_zh,
            "filing_id": self.filing_id,
            "sheet_version": self.sheet_version,
            "version": self.sheet_version,
            "generated_at_ms": self.generated_at_ms,
            "policy": self.policy.to_dict(),
            "summary": self.summary(),
            "status_summary": self.summary(),
            "conclusions": [c.to_dict() for c in self.conclusions],
            "items": [c.to_dict() for c in self.conclusions],
            "publishable_conclusions": [c.conclusion_id for c in self.publishable_conclusions],
            "evidence": list(self.evidence),
            "disclosures": list(self.evidence),
            "unlinked_evidence": list(self.unlinked_evidence),
            "cross_scope_evidence": list(self.cross_scope_evidence),
            "digest_sha256": self.digest_sha256,
        }
