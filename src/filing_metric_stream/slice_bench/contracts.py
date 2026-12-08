from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RunSignature:
    cut_mode: str
    chunk_count: int
    metric_tuples: tuple[tuple[int, str, str, str, str], ...]
    anomaly_codes: tuple[str, ...]
    digest_sha256: str
    conclusion_tuples: tuple[tuple[Any, ...], ...] = ()
    sheet_digest_sha256: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "cut_mode": self.cut_mode,
            "chunk_count": self.chunk_count,
            "metric_count": len(self.metric_tuples),
            "anomaly_count": len(self.anomaly_codes),
            "conclusion_count": len(self.conclusion_tuples),
            "anomaly_codes": list(self.anomaly_codes),
            "digest_sha256": self.digest_sha256,
            "sheet_digest_sha256": self.sheet_digest_sha256,
        }


@dataclass(frozen=True)
class CutEquivalenceReport:
    equivalent: bool
    payload_bytes: int
    whole_digest: str
    one_byte_digest: str
    random_trials: int
    mismatched_modes: tuple[str, ...] = field(default_factory=tuple)
    metric_count: int = 0
    anomaly_count: int = 0
    conclusion_count: int = 0
    whole_sheet_digest: str = ""
    one_byte_sheet_digest: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "equivalent": self.equivalent,
            "payload_bytes": self.payload_bytes,
            "whole_digest": self.whole_digest,
            "one_byte_digest": self.one_byte_digest,
            "random_trials": self.random_trials,
            "mismatched_modes": list(self.mismatched_modes),
            "metric_count": self.metric_count,
            "anomaly_count": self.anomaly_count,
            "conclusion_count": self.conclusion_count,
            "whole_sheet_digest": self.whole_sheet_digest,
            "one_byte_sheet_digest": self.one_byte_sheet_digest,
        }


@dataclass(frozen=True)
class BenchMetrics:
    rows_requested: int
    rows_processed: int
    metrics_emitted: int
    anomalies_quarantined: int
    total_bytes: int
    chunk_size: int
    chunk_count: int
    elapsed_ms: float
    rows_per_sec: float
    metrics_per_sec: float
    p50_chunk_ms: float
    p95_chunk_ms: float
    p99_chunk_ms: float
    peak_memory_bytes: int
    bytes_per_row_overhead: float

    def to_dict(self) -> dict[str, object]:
        return {
            "rows_requested": self.rows_requested,
            "rows_processed": self.rows_processed,
            "metrics_emitted": self.metrics_emitted,
            "anomalies_quarantined": self.anomalies_quarantined,
            "total_bytes": self.total_bytes,
            "chunk_size": self.chunk_size,
            "chunk_count": self.chunk_count,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "rows_per_sec": round(self.rows_per_sec, 2),
            "metrics_per_sec": round(self.metrics_per_sec, 2),
            "p50_chunk_ms": round(self.p50_chunk_ms, 4),
            "p95_chunk_ms": round(self.p95_chunk_ms, 4),
            "p99_chunk_ms": round(self.p99_chunk_ms, 4),
            "peak_memory_bytes": self.peak_memory_bytes,
            "bytes_per_row_overhead": round(self.bytes_per_row_overhead, 2),
        }


@dataclass(frozen=True)
class FuzzCaseResult:
    case_name: str
    passed: bool
    cut_equivalent: bool
    metrics_committed: int
    quarantined_count: int
    error_codes: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "case_name": self.case_name,
            "passed": self.passed,
            "cut_equivalent": self.cut_equivalent,
            "metrics_committed": self.metrics_committed,
            "quarantined_count": self.quarantined_count,
            "error_codes": list(self.error_codes),
        }


@dataclass(frozen=True)
class FuzzReport:
    seed: int
    total_cases: int
    passed_cases: int
    all_cut_equivalent: bool
    total_quarantined: int
    error_code_histogram: dict[str, int]
    cases: tuple[FuzzCaseResult, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "seed": self.seed,
            "total_cases": self.total_cases,
            "passed_cases": self.passed_cases,
            "all_cut_equivalent": self.all_cut_equivalent,
            "total_quarantined": self.total_quarantined,
            "error_code_histogram": dict(self.error_code_histogram),
            "cases": [c.to_dict() for c in self.cases],
        }
