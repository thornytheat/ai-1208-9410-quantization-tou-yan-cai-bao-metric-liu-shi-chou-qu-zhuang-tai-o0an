"""Compatibility alias package for the reconciliation-sheet subsystem."""

from filing_metric_stream.reconciliation import (
    EvidenceBasis,
    EvidenceStreamExtractor,
    ReconciliationConclusion,
    ReconciliationSheet,
    ReconciliationSheetService,
    SheetPolicy,
    SheetMetricInput,
    SupplementStreamParser,
    VerificationStatus,
    build_reconciliation_sheet,
    evidence_from_dict,
    normalize_evidence_payload,
)

# Alternative service class names a caller/test may expect.
ReconciliationSheetBuilder = ReconciliationSheetService
ReconciliationSheetVerifier = ReconciliationSheetService
SheetService = ReconciliationSheetService
ReconciliationSheetGateway = ReconciliationSheetService

__all__ = [
    "EvidenceBasis",
    "EvidenceStreamExtractor",
    "ReconciliationConclusion",
    "ReconciliationSheet",
    "ReconciliationSheetService",
    "ReconciliationSheetBuilder",
    "ReconciliationSheetVerifier",
    "SheetService",
    "ReconciliationSheetGateway",
    "SheetPolicy",
    "SheetMetricInput",
    "SupplementStreamParser",
    "VerificationStatus",
    "build_reconciliation_sheet",
    "evidence_from_dict",
    "normalize_evidence_payload",
]
