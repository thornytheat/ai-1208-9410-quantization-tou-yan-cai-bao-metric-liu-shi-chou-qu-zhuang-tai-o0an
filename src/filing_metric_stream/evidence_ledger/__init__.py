"""Compatibility alias package for the disclosure-evidence ledger subsystem."""

from filing_metric_stream.reconciliation import (
    EvidenceBasis,
    EvidenceStreamExtractor,
    ReconciliationConclusion,
    ReconciliationSheet,
    ReconciliationSheetService,
    SheetPolicy,
    SupplementStreamParser,
    VerificationStatus,
    build_reconciliation_sheet,
    evidence_from_dict,
    normalize_evidence_payload,
)

EvidenceLedger = ReconciliationSheetService
EvidenceVerificationService = ReconciliationSheetService
DisclosureLedger = ReconciliationSheetService
EvidenceService = ReconciliationSheetService

__all__ = [
    "EvidenceBasis",
    "EvidenceLedger",
    "EvidenceService",
    "EvidenceStreamExtractor",
    "EvidenceVerificationService",
    "DisclosureLedger",
    "ReconciliationConclusion",
    "ReconciliationSheet",
    "ReconciliationSheetService",
    "SheetPolicy",
    "SupplementStreamParser",
    "VerificationStatus",
    "build_reconciliation_sheet",
    "evidence_from_dict",
    "normalize_evidence_payload",
]
