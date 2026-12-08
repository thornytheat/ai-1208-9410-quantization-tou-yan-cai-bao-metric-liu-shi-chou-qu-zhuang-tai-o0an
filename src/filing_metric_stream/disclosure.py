"""Top-level convenience module for supplementary disclosure intake."""

from .reconciliation import (
    EvidenceStreamExtractor,
    ReconciliationSheetService,
    SupplementStreamParser,
    build_reconciliation_sheet,
    evidence_from_dict,
    normalize_evidence_payload,
)

DisclosureService = ReconciliationSheetService
SupplementService = ReconciliationSheetService

__all__ = [
    "DisclosureService",
    "EvidenceStreamExtractor",
    "ReconciliationSheetService",
    "SupplementService",
    "SupplementStreamParser",
    "build_reconciliation_sheet",
    "evidence_from_dict",
    "normalize_evidence_payload",
]
