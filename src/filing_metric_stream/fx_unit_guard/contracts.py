from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum

from filing_metric_stream.anomalous_rows.contracts import AnomalyErrorCode
from filing_metric_stream.research_db.contracts import CommittedMetricRecord


class EmitMode(str, Enum):
    EARLY_STANDALONE = "early_standalone"
    BUFFERED_ROW = "buffered_row"
    QUARANTINED = "quarantined"


@dataclass(frozen=True)
class GuardConfig:
    strict_currency_symbol_match: bool = True
    reject_double_scale_suffix: bool = True
    enforce_row_declared_currency: bool = False
    quantize_dp: str = "0.01"
    check_dp: str = "0.0001"
    rounding_tolerance_enabled: bool = True


@dataclass(frozen=True)
class NormalizedMetric:
    filing_id: str
    row_seq: int
    period: str
    section: str
    metric_code: str
    raw_currency: str
    raw_scale: str
    raw_amount: Decimal
    base_currency: str
    normalized_amount: Decimal
    exact_amount: Decimal
    fx_rate_applied: Decimal
    scale_multiplier_applied: Decimal
    fx_version: str
    emit_mode: EmitMode

    def to_commit_record(self) -> CommittedMetricRecord:
        return CommittedMetricRecord(
            filing_id=self.filing_id,
            row_seq=self.row_seq,
            period=self.period,
            section=self.section,
            metric_code=self.metric_code,
            raw_currency=self.raw_currency,
            raw_scale=self.raw_scale,
            raw_amount=self.raw_amount,
            normalized_currency=self.base_currency,
            normalized_amount=self.normalized_amount,
            fx_version=self.fx_version,
            emit_mode=self.emit_mode.value,
            exact_amount=self.exact_amount,
            scale_factor=self.scale_multiplier_applied,
            fx_rate_applied=self.fx_rate_applied,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "period": self.period,
            "section": self.section,
            "metric_code": self.metric_code,
            "raw_currency": self.raw_currency,
            "raw_scale": self.raw_scale,
            "raw_amount": str(self.raw_amount),
            "base_currency": self.base_currency,
            "normalized_amount": str(self.normalized_amount),
            "fx_rate_applied": str(self.fx_rate_applied),
            "scale_multiplier_applied": str(self.scale_multiplier_applied),
            "fx_version": self.fx_version,
            "emit_mode": self.emit_mode.value,
        }


@dataclass(frozen=True)
class IdentityCheckResult:
    rule_name: str
    passed: bool
    lhs_value: Decimal
    rhs_value: Decimal
    delta: Decimal
    tolerance: Decimal

    def to_dict(self) -> dict[str, object]:
        return {
            "rule_name": self.rule_name,
            "passed": self.passed,
            "lhs_value": str(self.lhs_value),
            "rhs_value": str(self.rhs_value),
            "delta": str(self.delta),
            "tolerance": str(self.tolerance),
        }


@dataclass(frozen=True)
class GuardDecision:
    accepted: bool
    emit_mode: EmitMode
    metrics: tuple[NormalizedMetric, ...] = field(default_factory=tuple)
    identity_checks: tuple[IdentityCheckResult, ...] = field(default_factory=tuple)
    rejection_code: AnomalyErrorCode | None = None
    rejection_detail: str = ""
    raw_snippet: str = ""
    offset: int = 0

    def to_commit_records(self) -> list[CommittedMetricRecord]:
        return [m.to_commit_record() for m in self.metrics]
