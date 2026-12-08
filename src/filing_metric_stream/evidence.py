"""Top-level convenience module for the evidence ledger / reconciliation API."""

from .reconciliation import (
    EvidenceBasis,
    EvidenceStreamExtractor,
    ReconciliationConclusion,
    ReconciliationSheet,
    ReconciliationSheetService,
    SheetPolicy,
    VerificationStatus,
    build_reconciliation_sheet,
    normalize_evidence_payload,
)

# Common service aliases.
EvidenceLedger = ReconciliationSheetService
EvidenceService = ReconciliationSheetService
EvidenceVerificationService = ReconciliationSheetService
ReconciliationService = ReconciliationSheetService

__all__ = [
    "EvidenceBasis",
    "EvidenceLedger",
    "EvidenceService",
    "EvidenceStreamExtractor",
    "EvidenceVerificationService",
    "ReconciliationConclusion",
    "ReconciliationService",
    "ReconciliationSheet",
    "ReconciliationSheetService",
    "SheetPolicy",
    "VerificationStatus",
    "build_reconciliation_sheet",
    "normalize_evidence_payload",
]
