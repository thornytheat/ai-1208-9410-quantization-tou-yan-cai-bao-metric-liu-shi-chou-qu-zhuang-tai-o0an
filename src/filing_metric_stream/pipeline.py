from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import os
from pathlib import Path
import tempfile
import threading

from .anomalous_rows import AnomalousRowsBay, AnomalyErrorCode, ResyncDirective
from .figure_lexer import IncrementalFigureLexer, LexerConfig
from .fx_unit_guard import FxUnitGuard, GuardConfig
from .metric_fsm import FinancialMetricFSM, FsmConfig, FsmEventKind
from .report_feeder import FeederConfig, ReportFeeder
from .reconciliation import (
    EvidenceStreamExtractor,
    ReconciliationSheetService,
    SupplementStreamParser,
)
from .research_db import (
    CommittedMetricRecord,
    FxRuleVersion,
    ResearchDatabase,
)
from .slice_bench import SliceBenchSuite
from .unicode_join import DecoderConfig, IncrementalUtf8Joiner


def default_data_dir() -> Path:
    env_dir = os.environ.get("APP_DATA_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "filing_metric_stream_data"


@dataclass(frozen=True)
class PipelineConfig:
    data_dir: Path | None = None
    feeder_config: FeederConfig = FeederConfig()
    decoder_config: DecoderConfig = DecoderConfig()
    lexer_config: LexerConfig = LexerConfig()
    fsm_config: FsmConfig = FsmConfig()
    guard_config: GuardConfig = GuardConfig()


@dataclass
class _ActivePipelineSession:
    filing_id: str
    issuer: str
    bound_rule: FxRuleVersion
    joiner: IncrementalUtf8Joiner
    lexer: IncrementalFigureLexer
    fsm: FinancialMetricFSM
    evidence_extractor: EvidenceStreamExtractor
    db_revision: int


def _to_anomaly_code(code_str: str) -> AnomalyErrorCode:
    try:
        return AnomalyErrorCode(code_str)
    except ValueError:
        return AnomalyErrorCode.MALFORMED_TAG


class FilingStreamPipeline:
    """End-to-end streaming orchestrator connecting all eight domain modules."""

    def __init__(self, config: PipelineConfig | None = None) -> None:
        self._config = config or PipelineConfig()
        data_dir = self._config.data_dir or default_data_dir()
        data_dir.mkdir(parents=True, exist_ok=True)
        self._db = ResearchDatabase(data_dir / "research.db")
        self._feeder = ReportFeeder(self._config.feeder_config)
        self._guard = FxUnitGuard(self._config.guard_config)
        self._bay = AnomalousRowsBay()
        self._bench = SliceBenchSuite()
        self._reconciliation = ReconciliationSheetService(self._db)
        self._supplement_streams: dict[str, SupplementStreamParser] = {}
        self._lock = threading.RLock()
        self._sessions: dict[str, _ActivePipelineSession] = {}

    @property
    def db(self) -> ResearchDatabase:
        return self._db

    @property
    def feeder(self) -> ReportFeeder:
        return self._feeder

    @property
    def anomaly_bay(self) -> AnomalousRowsBay:
        return self._bay

    @property
    def bench_suite(self) -> SliceBenchSuite:
        return self._bench

    @property
    def reconciliation(self) -> ReconciliationSheetService:
        return self._reconciliation

    def close(self) -> None:
        self._db.close()

    def active_fx_version(self) -> FxRuleVersion:
        return self._db.get_active_fx_version()

    def open_filing(
        self,
        filing_id: str,
        issuer: str = "UNKNOWN",
        metadata: dict[str, str] | None = None,
    ) -> dict[str, object]:
        with self._lock:
            active_rule = self._db.get_active_fx_version()
            db_session = self._db.create_filing_session(
                filing_id=filing_id,
                issuer=issuer,
                fx_version=active_rule,
            )
            feeder_snap = self._feeder.open_session(
                filing_id=filing_id,
                issuer=issuer,
                fx_version=active_rule.version_id,
                metadata=metadata,
            )
            self._sessions[filing_id] = _ActivePipelineSession(
                filing_id=filing_id,
                issuer=issuer,
                bound_rule=active_rule,
                joiner=IncrementalUtf8Joiner(self._config.decoder_config),
                lexer=IncrementalFigureLexer(self._config.lexer_config),
                fsm=FinancialMetricFSM(
                    filing_id=filing_id,
                    fx_rule=active_rule,
                    config=self._config.fsm_config,
                ),
                evidence_extractor=EvidenceStreamExtractor(filing_id),
                db_revision=db_session.revision,
            )
            return {
                "filing_id": filing_id,
                "issuer": issuer,
                "fx_version": active_rule.version_id,
                "fx_revision": active_rule.revision,
                "status": db_session.status,
                "feeder": feeder_snap.to_dict(),
            }

    def ingest_chunk(
        self,
        filing_id: str,
        payload: bytes,
        eof: bool = False,
    ) -> dict[str, object]:
        with self._lock:
            sess = self._sessions.get(filing_id)
            if sess is None:
                raise KeyError(f"Filing session not found: {filing_id}")

            db_sess = self._db.get_filing_session(filing_id)
            if db_sess.status == "INVALIDATED":
                return {
                    "filing_id": filing_id,
                    "status": "INVALIDATED",
                    "committed_count": 0,
                    "duplicate_count": 0,
                    "quarantined_count": 0,
                    "invalidation_reason": db_sess.invalidation_reason,
                }

            self._feeder.enqueue(filing_id=filing_id, payload=payload, eof=eof)
            envelopes = self._feeder.drain(filing_id=filing_id, max_chunks=64)

            active_rule = self._db.get_active_fx_version()
            to_commit: list[CommittedMetricRecord] = []
            new_anomalies = []
            inline_evidence: list = []
            rows_committed_delta = 0
            invalidated = False
            invalidation_reason = ""

            for env in envelopes:
                span = sess.joiner.feed(env.payload, final=env.eof)
                for issue in span.issues:
                    entry = self._bay.quarantine(
                        filing_id=filing_id,
                        row_seq=sess.fsm.snapshot().row_seq,
                        error_code=_to_anomaly_code(issue.code.value),
                        detail=issue.message,
                        raw_snippet=issue.raw_hex,
                        byte_offset=issue.byte_offset,
                        fx_version=sess.bound_rule.version_id,
                    )
                    new_anomalies.append(entry)

                tokens = sess.lexer.feed_span(span, final=env.eof)
                inline_evidence.extend(
                    sess.evidence_extractor.feed_tokens(tokens, final=env.eof)
                )
                events = sess.fsm.feed_tokens(tokens, final=env.eof)

                for ev in events:
                    if ev.kind == FsmEventKind.FSM_ERROR and ev.error is not None:
                        entry = self._bay.quarantine(
                            filing_id=filing_id,
                            row_seq=ev.error.row_seq,
                            error_code=_to_anomaly_code(ev.error.error_code),
                            detail=ev.error.detail,
                            raw_snippet=ev.error.raw_snippet,
                            byte_offset=ev.error.offset,
                            fx_version=sess.bound_rule.version_id,
                        )
                        new_anomalies.append(entry)
                        if entry.directive == ResyncDirective.INVALIDATE_SESSION:
                            invalidated = True
                            invalidation_reason = entry.detail
                    elif ev.kind == FsmEventKind.STANDALONE_METRIC and ev.standalone_metric is not None:
                        dec = self._guard.evaluate_standalone(
                            ev.standalone_metric, sess.bound_rule, active_rule
                        )
                        if dec.accepted:
                            to_commit.extend(dec.to_commit_records())
                            rows_committed_delta += 1
                        elif dec.rejection_code is not None:
                            entry = self._bay.quarantine(
                                filing_id=filing_id,
                                row_seq=ev.standalone_metric.row_seq,
                                error_code=dec.rejection_code,
                                detail=dec.rejection_detail,
                                raw_snippet=dec.raw_snippet,
                                byte_offset=dec.offset,
                                fx_version=sess.bound_rule.version_id,
                            )
                            new_anomalies.append(entry)
                            if entry.directive == ResyncDirective.INVALIDATE_SESSION:
                                invalidated = True
                                invalidation_reason = dec.rejection_detail
                    elif ev.kind == FsmEventKind.TABLE_ROW_COMPLETE and ev.table_row is not None:
                        dec = self._guard.evaluate_table_row(
                            ev.table_row, sess.bound_rule, active_rule
                        )
                        if dec.accepted:
                            self._bay.mark_healthy_row(filing_id)
                            to_commit.extend(dec.to_commit_records())
                            rows_committed_delta += 1
                        elif dec.rejection_code is not None:
                            entry = self._bay.quarantine(
                                filing_id=filing_id,
                                row_seq=ev.table_row.row_seq,
                                error_code=dec.rejection_code,
                                detail=dec.rejection_detail,
                                raw_snippet=dec.raw_snippet,
                                byte_offset=dec.offset,
                                fx_version=sess.bound_rule.version_id,
                            )
                            new_anomalies.append(entry)
                            if entry.directive == ResyncDirective.INVALIDATE_SESSION:
                                invalidated = True
                                invalidation_reason = dec.rejection_detail

            commit_res = self._db.commit_metrics(to_commit)
            if new_anomalies:
                self._db.record_anomalies([a.to_db_record() for a in new_anomalies])

            reconciliation_version = 0
            evidence_inserted = 0
            if inline_evidence:
                evidence_batch = self._reconciliation.append_records(
                    filing_id,
                    inline_evidence,
                    reason="inline_disclosure_stream",
                )
                reconciliation_version = int(evidence_batch["sheet_version"])
                evidence_inserted = int(evidence_batch["inserted"])

            dec_snap = sess.joiner.snapshot()
            next_status = "ACTIVE"
            if invalidated:
                next_status = "INVALIDATED"
                self._feeder.invalidate_session(filing_id, reason=invalidation_reason)
            elif eof:
                next_status = "COMPLETED"

            updated_sess = self._db.update_session_checkpoint(
                filing_id=filing_id,
                expected_revision=sess.db_revision,
                bytes_processed=dec_snap.total_bytes_committed,
                codepoints_processed=dec_snap.total_codepoints,
                rows_committed_delta=rows_committed_delta,
                anomalies_delta=len(new_anomalies),
                status=next_status,
                invalidation_reason=invalidation_reason if invalidated else None,
            )
            sess.db_revision = updated_sess.revision

            return {
                "filing_id": filing_id,
                "status": updated_sess.status,
                "fx_version": sess.bound_rule.version_id,
                "active_fx_version": active_rule.version_id,
                "committed_count": commit_res.inserted_count,
                "duplicate_count": commit_res.duplicate_count,
                "quarantined_count": len(new_anomalies),
                "bytes_processed": updated_sess.bytes_processed,
                "codepoints_processed": updated_sess.codepoints_processed,
                "invalidation_reason": updated_sess.invalidation_reason,
                "reconciliation_version": reconciliation_version,
                "evidence_inserted": evidence_inserted,
            }

    def publish_fx_version(
        self,
        version_id: str,
        base_currency: str,
        rates_to_base: dict[str, Decimal | str],
        identity_tolerance: Decimal | str = Decimal("0.01"),
        expected_active_revision: int | None = None,
        invalidate_stale: bool = True,
    ) -> dict[str, object]:
        dec_rates = {k: Decimal(str(v)) for k, v in rates_to_base.items()}
        with self._lock:
            rule = self._db.publish_fx_version(
                version_id=version_id,
                base_currency=base_currency,
                rates_to_base=dec_rates,
                identity_tolerance=Decimal(str(identity_tolerance)),
                expected_active_revision=expected_active_revision,
            )
            invalidated_ids: list[str] = []
            if invalidate_stale:
                reason = f"FX rules updated to {rule.version_id} (rev {rule.revision})"
                invalidated_ids = self._db.invalidate_stale_sessions(
                    active_fx_version=rule.version_id,
                    reason=reason,
                )
                for fid in invalidated_ids:
                    if fid in self._sessions:
                        bound_ver = self._sessions[fid].bound_rule.version_id
                        entry = self._bay.quarantine(
                            filing_id=fid,
                            row_seq=self._sessions[fid].fsm.snapshot().row_seq,
                            error_code=AnomalyErrorCode.STALE_FX_VERSION,
                            detail=reason,
                            raw_snippet=f"bound={bound_ver} active={rule.version_id}",
                            byte_offset=self._sessions[fid].joiner.snapshot().total_bytes_committed,
                            fx_version=bound_ver,
                        )
                        self._db.record_anomalies([entry.to_db_record()])
                        self._feeder.invalidate_session(fid, reason=reason)
                        self._sessions[fid].db_revision = self._db.get_filing_session(fid).revision

            return {
                "fx_version": rule.to_dict(),
                "invalidated_filings": invalidated_ids,
            }

    def get_filing_metrics(self, filing_id: str) -> dict[str, object]:
        session = self._db.get_filing_session(filing_id)
        metrics = self._db.list_metrics(filing_id)
        anomalies = self._db.list_anomalies(filing_id)
        sheet = self._reconciliation.get_sheet_dict(filing_id)
        return {
            "session": session.to_dict(),
            "metrics_count": len(metrics),
            "metrics": [m.to_dict() for m in metrics],
            "anomalies_count": len(anomalies),
            "anomalies": [a.to_dict() for a in anomalies],
            "reconciliation_sheet": sheet,
            "reconciliation": sheet,
            "sheet": sheet,
        }

    # ------------------------------------------------------------------
    # Reconciliation sheet (勾稽单) and late supplementary disclosure intake
    # ------------------------------------------------------------------

    def add_evidence(
        self,
        filing_id: str,
        evidence: object,
        *,
        reason: str = "supplementary_disclosure",
    ) -> dict[str, object]:
        """Ingest structured disclosure evidence (single record, list, or batch).

        Every call appends one atomic evidence batch and bumps the filing's sheet
        version; concurrent sheet reads always see a single consistent version.
        """
        with self._lock:
            return self._reconciliation.append_evidence(filing_id, evidence, reason=reason)

    # Descriptive aliases for callers that prefer the domain vocabulary.
    def add_disclosure_evidence(self, filing_id: str, evidence: object, **kwargs: object) -> dict[str, object]:
        return self.add_evidence(filing_id, evidence, **kwargs)  # type: ignore[arg-type]

    def record_evidence(self, filing_id: str, evidence: object, **kwargs: object) -> dict[str, object]:
        return self.add_evidence(filing_id, evidence, **kwargs)  # type: ignore[arg-type]

    def ingest_evidence(self, filing_id: str, evidence: object, **kwargs: object) -> dict[str, object]:
        return self.add_evidence(filing_id, evidence, **kwargs)  # type: ignore[arg-type]

    def ingest_supplement_chunk(
        self,
        filing_id: str,
        payload: bytes,
        eof: bool = False,
    ) -> dict[str, object]:
        """Stream a late supplementary-disclosure byte stream through the same
        cut-invariant UTF-8/lexer/evidence pipeline, persisting extracted basis."""
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("payload must be bytes")
        raw = bytes(payload)
        with self._lock:
            self._db.get_filing_session(filing_id)  # raises SESSION_NOT_FOUND
            parser = self._supplement_streams.get(filing_id)
            if parser is None:
                parser = SupplementStreamParser(filing_id)
                self._supplement_streams[filing_id] = parser

            records, issues = parser.feed(raw, final=eof)
            for issue in issues:
                entry = self._bay.quarantine(
                    filing_id=filing_id,
                    row_seq=0,
                    error_code=_to_anomaly_code(issue.code.value),
                    detail=issue.message,
                    raw_snippet=issue.raw_hex,
                    byte_offset=issue.byte_offset,
                    fx_version=self._db.get_active_fx_version().version_id,
                )
                self._db.record_anomalies([entry.to_db_record()])

            batch = {"sheet_version": 0, "inserted": 0, "duplicates": 0, "evidence_count": 0}
            if records:
                batch = self._reconciliation.append_records(
                    filing_id, records, reason="late_supplement_stream"
                )
            return {
                "filing_id": filing_id,
                "status": "COMPLETED" if eof else "ACTIVE",
                "evidence_extracted": len(records),
                "reconciliation_version": batch["sheet_version"],
                "evidence_inserted": batch["inserted"],
                "duplicate_count": batch["duplicates"],
                "decode_issues": len(issues),
            }

    def ingest_disclosure_chunk(self, filing_id: str, payload: bytes, eof: bool = False) -> dict[str, object]:
        return self.ingest_supplement_chunk(filing_id, payload, eof=eof)

    def get_reconciliation_sheet(
        self,
        filing_id: str,
        version: int | None = None,
    ) -> dict[str, object]:
        """Return the versioned 勾稽单; ``version`` pins a historical snapshot."""
        return self._reconciliation.get_sheet_dict(filing_id, at_version=version)

    def get_sheet(self, filing_id: str, version: int | None = None) -> dict[str, object]:
        return self.get_reconciliation_sheet(filing_id, version=version)

    def list_evidence(
        self,
        filing_id: str,
        version: int | None = None,
    ) -> dict[str, object]:
        """List visible disclosure evidence for a filing at a given sheet version."""
        self._db.get_filing_session(filing_id)
        records = self._db.list_evidence(filing_id, up_to_version=version)
        effective = version if version is not None else self._db.get_latest_sheet_version(filing_id)
        return {
            "filing_id": filing_id,
            "sheet_version": effective,
            "evidence_count": len(records),
            "evidence": [r.to_dict() for r in records],
            "disclosures": [r.to_dict() for r in records],
        }

    def get_reconciliation(self, filing_id: str, version: int | None = None) -> dict[str, object]:
        return self.get_reconciliation_sheet(filing_id, version=version)

    def build_reconciliation_sheet(
        self,
        filing_id: str,
        version: int | None = None,
    ) -> dict[str, object]:
        return self.get_reconciliation_sheet(filing_id, version=version)

    def publish_reconciliation_sheet(
        self,
        filing_id: str,
        version: int | None = None,
        publisher: str = "research",
    ) -> dict[str, object]:
        """Record a publication of the current (or pinned) sheet snapshot."""
        with self._lock:
            return self._reconciliation.publish_sheet(
                filing_id, at_version=version, publisher=publisher
            )

    def publish_sheet(
        self,
        filing_id: str,
        version: int | None = None,
        publisher: str = "research",
    ) -> dict[str, object]:
        return self.publish_reconciliation_sheet(filing_id, version=version, publisher=publisher)
