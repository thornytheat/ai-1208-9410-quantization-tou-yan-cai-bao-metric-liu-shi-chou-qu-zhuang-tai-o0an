from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class FsmState(str, Enum):
    NARRATIVE = "NARRATIVE"
    IN_TABLE_ROW = "IN_TABLE_ROW"
    IN_METRIC = "IN_METRIC"
    RESYNC_ROW = "RESYNC_ROW"
    FINALIZED = "FINALIZED"


class FsmEventKind(str, Enum):
    STANDALONE_METRIC = "STANDALONE_METRIC"
    TABLE_ROW_COMPLETE = "TABLE_ROW_COMPLETE"
    FSM_ERROR = "FSM_ERROR"


@dataclass(frozen=True)
class FsmConfig:
    max_nesting_depth: int = 6
    max_row_metrics: int = 64
    max_metric_text_chars: int = 128

    def validate(self) -> None:
        if self.max_nesting_depth < 2:
            raise ValueError("max_nesting_depth must be >= 2")
        if self.max_row_metrics < 1:
            raise ValueError("max_row_metrics must be >= 1")
        if self.max_metric_text_chars < 16:
            raise ValueError("max_metric_text_chars must be >= 16")


@dataclass(frozen=True)
class RawMetricItem:
    filing_id: str
    row_seq: int
    period: str
    section: str
    code: str
    currency: str
    scale: str
    raw_value_text: str
    fx_version: str
    in_table_row: bool
    start_offset: int
    end_offset: int
    attributes: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "period": self.period,
            "section": self.section,
            "code": self.code,
            "currency": self.currency,
            "scale": self.scale,
            "raw_value_text": self.raw_value_text,
            "fx_version": self.fx_version,
            "in_table_row": self.in_table_row,
            "start_offset": self.start_offset,
            "end_offset": self.end_offset,
        }


@dataclass(frozen=True)
class RawTableRow:
    filing_id: str
    row_seq: int
    period: str
    section: str
    default_currency: str
    default_scale: str
    fx_version: str
    metrics: tuple[RawMetricItem, ...]
    start_offset: int
    end_offset: int

    def to_dict(self) -> dict[str, object]:
        return {
            "filing_id": self.filing_id,
            "row_seq": self.row_seq,
            "period": self.period,
            "section": self.section,
            "default_currency": self.default_currency,
            "default_scale": self.default_scale,
            "fx_version": self.fx_version,
            "metric_count": len(self.metrics),
            "metrics": [m.to_dict() for m in self.metrics],
            "start_offset": self.start_offset,
            "end_offset": self.end_offset,
        }


@dataclass(frozen=True)
class FsmErrorEvent:
    filing_id: str
    row_seq: int
    error_code: str
    detail: str
    raw_snippet: str
    offset: int
    fx_version: str


@dataclass(frozen=True)
class FsmEvent:
    kind: FsmEventKind
    standalone_metric: RawMetricItem | None = None
    table_row: RawTableRow | None = None
    error: FsmErrorEvent | None = None


@dataclass(frozen=True)
class FsmSnapshot:
    filing_id: str
    fx_version: str
    state: FsmState
    nesting_depth: int
    row_seq: int
    rows_emitted: int
    standalone_metrics_emitted: int
    error_count: int
    active_section: str
    active_period: str
