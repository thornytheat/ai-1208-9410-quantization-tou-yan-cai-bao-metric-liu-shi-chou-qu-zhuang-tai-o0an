from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import threading
import time

from .contracts import (
    CommittedMetricRecord,
    DbErrorCode,
    FilingSessionRecord,
    FxRuleVersion,
    MetricCommitResult,
    QuarantinedAnomalyRecord,
    ResearchDbError,
)

DEFAULT_RATES_TO_CNY: dict[str, Decimal] = {
    "CNY": Decimal("1.000000"),
    "USD": Decimal("7.245000"),
    "HKD": Decimal("0.931000"),
}

DEFAULT_SCALE_MULTIPLIERS: dict[str, Decimal] = {
    "unit": Decimal("1"),
    "thousand": Decimal("1000"),
    "million": Decimal("1000000"),
    "billion": Decimal("1000000000"),
}


def _now_ms() -> int:
    return int(time.time() * 1000)


class ResearchDatabase:
    """SQLite WAL repository for versioned FX rules, checkpoints, and idempotent metric commits."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._configure_pragmas()
        self._init_schema()
        self._ensure_default_fx_version()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""

    def _configure_pragmas(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=5000")

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS fx_rule_versions (
                    version_id TEXT PRIMARY KEY,
                    revision INTEGER NOT NULL,
                    base_currency TEXT NOT NULL,
                    rates_json TEXT NOT NULL,
                    scales_json TEXT NOT NULL,
                    identity_tolerance TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0,
                    created_at_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS filing_sessions (
                    filing_id TEXT PRIMARY KEY,
                    issuer TEXT NOT NULL,
                    fx_version TEXT NOT NULL,
                    fx_revision INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    bytes_processed INTEGER NOT NULL DEFAULT 0,
                    codepoints_processed INTEGER NOT NULL DEFAULT 0,
                    rows_committed INTEGER NOT NULL DEFAULT 0,
                    anomalies_count INTEGER NOT NULL DEFAULT 0,
                    invalidation_reason TEXT NOT NULL DEFAULT '',
                    updated_at_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS committed_metrics (
                    idempotency_key TEXT PRIMARY KEY,
                    filing_id TEXT NOT NULL,
                    row_seq INTEGER NOT NULL,
                    period TEXT NOT NULL,
                    section TEXT NOT NULL,
                    metric_code TEXT NOT NULL,
                    raw_currency TEXT NOT NULL,
                    raw_scale TEXT NOT NULL,
                    raw_amount TEXT NOT NULL,
                    normalized_currency TEXT NOT NULL,
                    normalized_amount TEXT NOT NULL,
                    fx_version TEXT NOT NULL,
                    emit_mode TEXT NOT NULL,
                    committed_at_ms INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_committed_metrics_filing
                    ON committed_metrics(filing_id, row_seq);

                CREATE TABLE IF NOT EXISTS quarantined_anomalies (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filing_id TEXT NOT NULL,
                    row_seq INTEGER NOT NULL,
                    error_code TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    raw_snippet TEXT NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    fx_version TEXT NOT NULL,
                    created_at_ms INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_anomalies_filing
                    ON quarantined_anomalies(filing_id, id);
                """
            )

    def _ensure_default_fx_version(self) -> None:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM fx_rule_versions").fetchone()
            if row and int(row["cnt"]) == 0:
                self.publish_fx_version(
                    version_id="fx-2025Q4-v1",
                    base_currency="CNY",
                    rates_to_base=DEFAULT_RATES_TO_CNY,
                    scale_multipliers=DEFAULT_SCALE_MULTIPLIERS,
                    identity_tolerance=Decimal("0.01"),
                    expected_active_revision=0,
                )

    def publish_fx_version(
        self,
        version_id: str,
        base_currency: str,
        rates_to_base: dict[str, Decimal],
        scale_multipliers: dict[str, Decimal] | None = None,
        identity_tolerance: Decimal = Decimal("0.01"),
        expected_active_revision: int | None = None,
    ) -> FxRuleVersion:
        cleaned_ver = version_id.strip()
        cleaned_base = base_currency.strip().upper()
        if not cleaned_ver or not cleaned_base:
            raise ResearchDbError(DbErrorCode.INVALID_FX_RULE, "version_id and base_currency are required")
        normalized_rates = {k.strip().upper(): Decimal(str(v)) for k, v in rates_to_base.items()}
        if cleaned_base not in normalized_rates or normalized_rates[cleaned_base] != Decimal("1"):
            raise ResearchDbError(
                DbErrorCode.INVALID_FX_RULE,
                f"Base currency {cleaned_base} must have rate 1",
            )
        for cur, rate in normalized_rates.items():
            if rate <= Decimal("0"):
                raise ResearchDbError(DbErrorCode.INVALID_FX_RULE, f"FX rate for {cur} must be > 0")
        scales = {
            k.strip().lower(): Decimal(str(v))
            for k, v in (scale_multipliers or DEFAULT_SCALE_MULTIPLIERS).items()
        }
        tol = Decimal(str(identity_tolerance))
        if tol < Decimal("0"):
            raise ResearchDbError(DbErrorCode.INVALID_FX_RULE, "identity_tolerance cannot be negative")

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur_active = self._conn.execute(
                    "SELECT version_id, revision FROM fx_rule_versions WHERE is_active = 1 LIMIT 1"
                ).fetchone()
                current_rev = int(cur_active["revision"]) if cur_active else 0
                if expected_active_revision is not None and current_rev != expected_active_revision:
                    raise ResearchDbError(
                        DbErrorCode.OPTIMISTIC_LOCK_CONFLICT,
                        f"Expected active FX revision {expected_active_revision}, found {current_rev}",
                    )
                exists = self._conn.execute(
                    "SELECT 1 FROM fx_rule_versions WHERE version_id = ?", (cleaned_ver,)
                ).fetchone()
                if exists:
                    raise ResearchDbError(
                        DbErrorCode.FX_VERSION_EXISTS,
                        f"FX version {cleaned_ver} already exists",
                    )
                next_rev = current_rev + 1
                now_ms = _now_ms()
                self._conn.execute("UPDATE fx_rule_versions SET is_active = 0 WHERE is_active = 1")
                self._conn.execute(
                    """
                    INSERT INTO fx_rule_versions (
                        version_id, revision, base_currency, rates_json, scales_json,
                        identity_tolerance, is_active, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                    """,
                    (
                        cleaned_ver,
                        next_rev,
                        cleaned_base,
                        json.dumps({k: str(v) for k, v in normalized_rates.items()}, sort_keys=True),
                        json.dumps({k: str(v) for k, v in scales.items()}, sort_keys=True),
                        str(tol),
                        now_ms,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return FxRuleVersion(
                version_id=cleaned_ver,
                revision=next_rev,
                base_currency=cleaned_base,
                rates_to_base=normalized_rates,
                scale_multipliers=scales,
                identity_tolerance=tol,
                is_active=True,
                created_at_ms=now_ms,
            )

    def get_active_fx_version(self) -> FxRuleVersion:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM fx_rule_versions WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            if row is None:
                raise ResearchDbError(DbErrorCode.FX_VERSION_NOT_FOUND, "No active FX version")
            return self._row_to_fx_version(row)

    def get_fx_version(self, version_id: str) -> FxRuleVersion:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM fx_rule_versions WHERE version_id = ?", (version_id,)
            ).fetchone()
            if row is None:
                raise ResearchDbError(
                    DbErrorCode.FX_VERSION_NOT_FOUND, f"FX version not found: {version_id}"
                )
            return self._row_to_fx_version(row)

    def list_fx_versions(self) -> list[FxRuleVersion]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM fx_rule_versions ORDER BY revision DESC"
            ).fetchall()
            return [self._row_to_fx_version(r) for r in rows]

    def create_filing_session(
        self,
        filing_id: str,
        issuer: str,
        fx_version: FxRuleVersion | None = None,
    ) -> FilingSessionRecord:
        cleaned_id = filing_id.strip()
        if not cleaned_id:
            raise ValueError("filing_id must be non-empty")
        with self._lock:
            rule = fx_version or self.get_active_fx_version()
            now_ms = _now_ms()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                exists = self._conn.execute(
                    "SELECT 1 FROM filing_sessions WHERE filing_id = ?", (cleaned_id,)
                ).fetchone()
                if exists:
                    raise ResearchDbError(
                        DbErrorCode.SESSION_EXISTS, f"Filing session already exists: {cleaned_id}"
                    )
                self._conn.execute(
                    """
                    INSERT INTO filing_sessions (
                        filing_id, issuer, fx_version, fx_revision, status, revision,
                        bytes_processed, codepoints_processed, rows_committed,
                        anomalies_count, invalidation_reason, updated_at_ms
                    ) VALUES (?, ?, ?, ?, 'ACTIVE', 1, 0, 0, 0, 0, '', ?)
                    """,
                    (cleaned_id, issuer.strip() or "UNKNOWN", rule.version_id, rule.revision, now_ms),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return self.get_filing_session(cleaned_id)

    def get_filing_session(self, filing_id: str) -> FilingSessionRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM filing_sessions WHERE filing_id = ?", (filing_id,)
            ).fetchone()
            if row is None:
                raise ResearchDbError(
                    DbErrorCode.SESSION_NOT_FOUND, f"Filing session not found: {filing_id}"
                )
            return self._row_to_session(row)

    def update_session_checkpoint(
        self,
        filing_id: str,
        expected_revision: int,
        bytes_processed: int,
        codepoints_processed: int,
        rows_committed_delta: int = 0,
        anomalies_delta: int = 0,
        status: str | None = None,
        invalidation_reason: str | None = None,
    ) -> FilingSessionRecord:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM filing_sessions WHERE filing_id = ?", (filing_id,)
                ).fetchone()
                if row is None:
                    raise ResearchDbError(
                        DbErrorCode.SESSION_NOT_FOUND, f"Filing session not found: {filing_id}"
                    )
                current_rev = int(row["revision"])
                if current_rev != expected_revision:
                    raise ResearchDbError(
                        DbErrorCode.OPTIMISTIC_LOCK_CONFLICT,
                        f"Session {filing_id} expected revision {expected_revision}, found {current_rev}",
                    )
                next_status = status or str(row["status"])
                next_reason = (
                    invalidation_reason
                    if invalidation_reason is not None
                    else str(row["invalidation_reason"])
                )
                now_ms = _now_ms()
                self._conn.execute(
                    """
                    UPDATE filing_sessions
                    SET status = ?,
                        revision = ?,
                        bytes_processed = ?,
                        codepoints_processed = ?,
                        rows_committed = rows_committed + ?,
                        anomalies_count = anomalies_count + ?,
                        invalidation_reason = ?,
                        updated_at_ms = ?
                    WHERE filing_id = ? AND revision = ?
                    """,
                    (
                        next_status,
                        current_rev + 1,
                        bytes_processed,
                        codepoints_processed,
                        rows_committed_delta,
                        anomalies_delta,
                        next_reason,
                        now_ms,
                        filing_id,
                        expected_revision,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return self.get_filing_session(filing_id)

    def invalidate_stale_sessions(self, active_fx_version: str, reason: str = "") -> list[str]:
        with self._lock:
            now_ms = _now_ms()
            detail = reason or f"Superseded by FX version {active_fx_version}"
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    """
                    SELECT filing_id FROM filing_sessions
                    WHERE status = 'ACTIVE' AND fx_version != ?
                    """,
                    (active_fx_version,),
                ).fetchall()
                stale_ids = [str(r["filing_id"]) for r in rows]
                if stale_ids:
                    self._conn.execute(
                        """
                        UPDATE filing_sessions
                        SET status = 'INVALIDATED',
                            revision = revision + 1,
                            invalidation_reason = ?,
                            updated_at_ms = ?
                        WHERE status = 'ACTIVE' AND fx_version != ?
                        """,
                        (detail, now_ms, active_fx_version),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return stale_ids

    def commit_metrics(self, records: list[CommittedMetricRecord]) -> MetricCommitResult:
        if not records:
            return MetricCommitResult(inserted_count=0, duplicate_count=0, idempotency_keys=())
        now_ms = _now_ms()
        inserted = 0
        duplicates = 0
        keys: list[str] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for rec in records:
                    key = rec.idempotency_key
                    keys.append(key)
                    cursor = self._conn.execute(
                        """
                        INSERT OR IGNORE INTO committed_metrics (
                            idempotency_key, filing_id, row_seq, period, section, metric_code,
                            raw_currency, raw_scale, raw_amount, normalized_currency,
                            normalized_amount, fx_version, emit_mode, committed_at_ms
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            key,
                            rec.filing_id,
                            rec.row_seq,
                            rec.period,
                            rec.section,
                            rec.metric_code,
                            rec.raw_currency,
                            rec.raw_scale,
                            str(rec.raw_amount),
                            rec.normalized_currency,
                            str(rec.normalized_amount),
                            rec.fx_version,
                            rec.emit_mode,
                            now_ms,
                        ),
                    )
                    if cursor.rowcount == 1:
                        inserted += 1
                    else:
                        duplicates += 1
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return MetricCommitResult(
            inserted_count=inserted,
            duplicate_count=duplicates,
            idempotency_keys=tuple(keys),
        )

    def record_anomalies(self, anomalies: list[QuarantinedAnomalyRecord]) -> int:
        if not anomalies:
            return 0
        now_ms = _now_ms()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.executemany(
                    """
                    INSERT INTO quarantined_anomalies (
                        filing_id, row_seq, error_code, detail, raw_snippet,
                        byte_offset, fx_version, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            a.filing_id,
                            a.row_seq,
                            a.error_code,
                            a.detail,
                            a.raw_snippet[:512],
                            a.byte_offset,
                            a.fx_version,
                            a.created_at_ms or now_ms,
                        )
                        for a in anomalies
                    ],
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return len(anomalies)

    def list_metrics(self, filing_id: str) -> list[CommittedMetricRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM committed_metrics
                WHERE filing_id = ?
                ORDER BY row_seq ASC, metric_code ASC
                """,
                (filing_id,),
            ).fetchall()
            return [
                CommittedMetricRecord(
                    filing_id=str(r["filing_id"]),
                    row_seq=int(r["row_seq"]),
                    period=str(r["period"]),
                    section=str(r["section"]),
                    metric_code=str(r["metric_code"]),
                    raw_currency=str(r["raw_currency"]),
                    raw_scale=str(r["raw_scale"]),
                    raw_amount=Decimal(str(r["raw_amount"])),
                    normalized_currency=str(r["normalized_currency"]),
                    normalized_amount=Decimal(str(r["normalized_amount"])),
                    fx_version=str(r["fx_version"]),
                    emit_mode=str(r["emit_mode"]),
                )
                for r in rows
            ]

    def list_anomalies(self, filing_id: str) -> list[QuarantinedAnomalyRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM quarantined_anomalies
                WHERE filing_id = ?
                ORDER BY id ASC
                """,
                (filing_id,),
            ).fetchall()
            return [
                QuarantinedAnomalyRecord(
                    filing_id=str(r["filing_id"]),
                    row_seq=int(r["row_seq"]),
                    error_code=str(r["error_code"]),
                    detail=str(r["detail"]),
                    raw_snippet=str(r["raw_snippet"]),
                    byte_offset=int(r["byte_offset"]),
                    fx_version=str(r["fx_version"]),
                    created_at_ms=int(r["created_at_ms"]),
                )
                for r in rows
            ]

    def _row_to_fx_version(self, row: sqlite3.Row) -> FxRuleVersion:
        rates = {k: Decimal(v) for k, v in json.loads(str(row["rates_json"])).items()}
        scales = {k: Decimal(v) for k, v in json.loads(str(row["scales_json"])).items()}
        return FxRuleVersion(
            version_id=str(row["version_id"]),
            revision=int(row["revision"]),
            base_currency=str(row["base_currency"]),
            rates_to_base=rates,
            scale_multipliers=scales,
            identity_tolerance=Decimal(str(row["identity_tolerance"])),
            is_active=bool(int(row["is_active"])),
            created_at_ms=int(row["created_at_ms"]),
        )

    def _row_to_session(self, row: sqlite3.Row) -> FilingSessionRecord:
        return FilingSessionRecord(
            filing_id=str(row["filing_id"]),
            issuer=str(row["issuer"]),
            fx_version=str(row["fx_version"]),
            fx_revision=int(row["fx_revision"]),
            status=str(row["status"]),
            revision=int(row["revision"]),
            bytes_processed=int(row["bytes_processed"]),
            codepoints_processed=int(row["codepoints_processed"]),
            rows_committed=int(row["rows_committed"]),
            anomalies_count=int(row["anomalies_count"]),
            invalidation_reason=str(row["invalidation_reason"]),
            updated_at_ms=int(row["updated_at_ms"]),
        )
