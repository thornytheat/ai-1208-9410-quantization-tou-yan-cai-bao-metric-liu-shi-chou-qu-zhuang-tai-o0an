"""Versioned reconciliation sheet (勾稽单) and disclosure-evidence verification.

Layers:

* :class:`EvidenceStreamExtractor` — cut-boundary-invariant incremental parser for
  structured supplementary-disclosure tags (``<evidence>`` / ``<disclosure>`` /
  ``<supplement>`` …) built on the same UTF-8 joiner + figure lexer primitives as
  the filing stream, so byte-sliced and whole-packet runs produce identical basis.
* :func:`build_reconciliation_sheet` — pure derivation of conclusions from committed
  metrics + visible evidence under a fixed sheet version. Scope matching is strict:
  only evidence sharing ``(filing_id, period, section)`` and targeting the rule or a
  required metric code can be a basis; cross-section/cross-period amount coincidences
  are recorded as rejected cross-scope evidence.
* :class:`ReconciliationSheetService` — SQLite-backed versioning, atomic evidence
  batches and consistent snapshot reads for concurrent queries.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import time
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_HALF_EVEN
from typing import Any, Mapping

from filing_metric_stream.figure_lexer.contracts import FigureToken, TokenKind
from filing_metric_stream.figure_lexer.service import IncrementalFigureLexer, parse_financial_figure
from filing_metric_stream.fx_unit_guard.identity import (
    RULE_BY_NAME,
    evaluate_identity_rules,
    rounding_half_width,
)
from filing_metric_stream.research_db.contracts import (
    CommittedMetricRecord,
    DisclosureEvidenceRecord,
    FxRuleVersion,
)
from filing_metric_stream.research_db.service import ResearchDatabase
from filing_metric_stream.unicode_join.contracts import DecoderIssue
from filing_metric_stream.unicode_join.service import IncrementalUtf8Joiner

from .contracts import (
    EvidenceBasis,
    PENDING_REASON_IDENTITY,
    PENDING_REASON_MISSING_EVIDENCE,
    ReconciliationConclusion,
    ReconciliationSheet,
    SheetMetricInput,
    SheetPolicy,
    VerificationStatus,
)

_QUANT_4 = Decimal("0.0001")


def _now_ms() -> int:
    return int(time.time() * 1000)


# ---------------------------------------------------------------------------
# Evidence payload normalization (JSON API + attribute alias tolerance)
# ---------------------------------------------------------------------------

_EVIDENCE_ID_KEYS = (
    "evidence_id", "basis_id", "disclosure_id", "supplement_id", "record_id", "eid", "id",
)
_PERIOD_KEYS = ("period", "period_id", "fiscal_period", "report_period", "期间")
_SECTION_KEYS = (
    "section", "statement", "section_type", "report_section", "report_type", "章节", "报表",
)
_CODE_KEYS = ("metric_code", "metric", "item_code", "metric_id", "item", "code", "指标编码")
_RULE_KEYS = (
    "rule_name", "rule", "identity_rule", "conclusion_code", "conclusion_id",
    "conclusion", "check", "identity", "勾稽规则",
)
_SOURCE_KEYS = ("source", "ref", "reference", "note_ref", "disclosure_ref", "basis_source", "origin", "来源")
_TITLE_KEYS = ("title", "name", "label", "caption", "标题")
_AMOUNT_KEYS = ("amount_text", "amount", "value", "figure", "figures", "number", "num", "金额")
_CURRENCY_KEYS = ("currency", "cur", "ccy", "币种")
_SCALE_KEYS = ("scale", "unit_scale", "magnitude", "量级")
_NOTE_KEYS = ("note", "detail", "description", "memo", "text", "备注")

_BATCH_LIST_KEYS = (
    "evidence", "evidences", "records", "items", "supplements", "supplement",
    "disclosures", "disclosure_list", "basis",
)


def _first_key(data: Mapping[str, Any], keys: tuple[str, ...], default: str = "") -> str:
    for key in keys:
        if key in data and data[key] is not None:
            value = data[key]
            if isinstance(value, (dict, list)):
                continue
            text = str(value).strip()
            if text:
                return text
    return default


def evidence_from_dict(data: Mapping[str, Any], filing_id: str) -> DisclosureEvidenceRecord:
    """Map a loose JSON evidence payload to a persistent record draft."""
    if not isinstance(data, Mapping):
        raise ValueError("evidence record must be a JSON object")
    return DisclosureEvidenceRecord(
        filing_id=str(data.get("filing_id") or filing_id).strip(),
        evidence_id=_first_key(data, _EVIDENCE_ID_KEYS),
        period=_first_key(data, _PERIOD_KEYS),
        section=_first_key(data, _SECTION_KEYS).strip().lower(),
        metric_code=_first_key(data, _CODE_KEYS).strip().upper(),
        rule_name=_first_key(data, _RULE_KEYS).strip().upper(),
        source=_first_key(data, _SOURCE_KEYS),
        title=_first_key(data, _TITLE_KEYS),
        amount_text=_first_key(data, _AMOUNT_KEYS),
        currency=_first_key(data, _CURRENCY_KEYS).strip().upper(),
        scale=_first_key(data, _SCALE_KEYS).strip().lower(),
        note=_first_key(data, _NOTE_KEYS),
    )


def normalize_evidence_payload(
    payload: Any,
    filing_id: str,
) -> list[DisclosureEvidenceRecord]:
    """Accept a single record, a list of records, or a batched envelope."""
    if isinstance(payload, DisclosureEvidenceRecord):
        return [payload]
    if isinstance(payload, Mapping):
        for list_key in _BATCH_LIST_KEYS:
            nested = payload.get(list_key)
            if isinstance(nested, list):
                records: list[DisclosureEvidenceRecord] = []
                for item in nested:
                    records.extend(normalize_evidence_payload(item, filing_id))
                return records
        return [evidence_from_dict(payload, filing_id)]
    if isinstance(payload, (list, tuple)):
        records = []
        for item in payload:
            records.extend(normalize_evidence_payload(item, filing_id))
        return records
    raise ValueError("Unsupported evidence payload: expected object or list of objects")


# ---------------------------------------------------------------------------
# Incremental XML-ish evidence tag extractor (cut invariant via shared lexer)
# ---------------------------------------------------------------------------

EVIDENCE_TAG_NAMES = frozenset(
    {
        "evidence",
        "disclosure",
        "supplement",
        "supplementary",
        "supplementary_disclosure",
        "evidence_record",
        "disclosure_evidence",
        "note_evidence",
        "evidence_note",
        "basis_record",
    }
)


@dataclass
class _ActiveEvidence:
    name: str
    attributes: dict[str, str]
    start_offset: int
    text_parts: list[str]
    text_len: int = 0


class EvidenceStreamExtractor:
    """Token-level state machine extracting structured disclosure evidence tags."""

    def __init__(self, filing_id: str, max_text_chars: int = 2048) -> None:
        self._filing_id = filing_id
        self._max_text_chars = max_text_chars
        self._active: _ActiveEvidence | None = None

    def feed_tokens(
        self, tokens: list[FigureToken], final: bool = False
    ) -> list[DisclosureEvidenceRecord]:
        records: list[DisclosureEvidenceRecord] = []
        for token in tokens:
            if token.kind == TokenKind.TEXT:
                if self._active is not None:
                    remaining = self._max_text_chars - self._active.text_len
                    if remaining > 0:
                        piece = token.text[:remaining]
                        self._active.text_parts.append(piece)
                        self._active.text_len += len(piece)
                continue

            if token.kind == TokenKind.SELF_CLOSING_TAG and token.name in EVIDENCE_TAG_NAMES:
                records.append(
                    self._build_record(token.name, token.attributes, "", token.start_offset)
                )
                continue

            if token.kind == TokenKind.OPEN_TAG and token.name in EVIDENCE_TAG_NAMES:
                self._active = _ActiveEvidence(
                    name=token.name,
                    attributes=dict(token.attributes),
                    start_offset=token.start_offset,
                    text_parts=[],
                )
                continue

            if token.kind == TokenKind.CLOSE_TAG:
                if self._active is not None and token.name == self._active.name:
                    body = "".join(self._active.text_parts).strip()
                    records.append(
                        self._build_record(
                            self._active.name,
                            self._active.attributes,
                            body,
                            self._active.start_offset,
                        )
                    )
                    self._active = None
                # Stray or mismatched evidence close tags are ignored; the shared
                # FSM/lexer owns the formal tag-error classification.

        # An evidence tag still open at EOF is incomplete and cannot serve as a
        # basis; drop it rather than emitting a partial disclosure.
        if final:
            self._active = None
        return records

    def _build_record(
        self,
        tag_name: str,
        attrs: Mapping[str, str],
        body_text: str,
        start_offset: int,
    ) -> DisclosureEvidenceRecord:
        def attr(keys: tuple[str, ...]) -> str:
            for key in keys:
                value = attrs.get(key)
                if value is not None and str(value).strip():
                    return str(value).strip()
            return ""

        amount_text = attr(_AMOUNT_KEYS) or body_text
        return DisclosureEvidenceRecord(
            filing_id=self._filing_id,
            evidence_id=attr(_EVIDENCE_ID_KEYS),
            period=attr(_PERIOD_KEYS),
            section=attr(_SECTION_KEYS).lower(),
            metric_code=attr(_CODE_KEYS).upper(),
            rule_name=attr(_RULE_KEYS).upper(),
            source=attr(_SOURCE_KEYS),
            title=attr(_TITLE_KEYS) or tag_name,
            amount_text=amount_text,
            currency=attr(_CURRENCY_KEYS).upper(),
            scale=attr(_SCALE_KEYS).lower(),
            note=attr(_NOTE_KEYS),
        )


class SupplementStreamParser:
    """Byte-level incremental parser for a late supplementary-disclosure stream."""

    def __init__(self, filing_id: str) -> None:
        self.filing_id = filing_id
        self.joiner = IncrementalUtf8Joiner()
        self.lexer = IncrementalFigureLexer()
        self.extractor = EvidenceStreamExtractor(filing_id)

    def feed(
        self, payload: bytes, final: bool = False
    ) -> tuple[list[DisclosureEvidenceRecord], tuple[DecoderIssue, ...]]:
        span = self.joiner.feed(payload, final=final)
        tokens = self.lexer.feed_span(span, final=final)
        records = self.extractor.feed_tokens(tokens, final=final)
        return records, span.issues


# ---------------------------------------------------------------------------
# Pure sheet derivation
# ---------------------------------------------------------------------------


def metric_input_from_record(
    rec: CommittedMetricRecord,
    fx_rules: Mapping[str, FxRuleVersion] | None = None,
) -> SheetMetricInput:
    rule = fx_rules.get(rec.fx_version) if fx_rules else None
    if rec.exact_amount is not None and rec.scale_factor is not None and rec.fx_rate_applied is not None:
        exact = rec.exact_amount
        scale_factor = rec.scale_factor
        fx_rate = rec.fx_rate_applied
    else:
        if rule is None:
            raise ValueError(f"Missing FX rule {rec.fx_version} for metric {rec.metric_code}")
        scale_factor = rule.scale_multipliers.get(rec.raw_scale, Decimal("1"))
        fx_rate = rule.rates_to_base.get(rec.raw_currency, Decimal("1"))
        exact = (rec.raw_amount * scale_factor * fx_rate).quantize(_QUANT_4, rounding=ROUND_HALF_EVEN)
    return SheetMetricInput(
        filing_id=rec.filing_id,
        row_seq=rec.row_seq,
        period=rec.period,
        section=rec.section,
        metric_code=rec.metric_code,
        exact_amount=exact,
        raw_amount=rec.raw_amount,
        scale_factor=scale_factor,
        fx_rate=fx_rate,
        fx_version=rec.fx_version,
        emit_mode=rec.emit_mode,
    )


def _evidence_amount_consistency(
    ev: DisclosureEvidenceRecord,
    target: SheetMetricInput | None,
    fx_rules: Mapping[str, FxRuleVersion],
    base_tolerance: Decimal,
) -> bool | None:
    """Compare an attested evidence figure with the committed target metric.

    Returns True/False when the evidence carries a parseable figure that can be
    compared; None when there is no figure/target (qualitative note basis).
    """
    if not ev.amount_text.strip() or target is None:
        return None
    try:
        parsed = parse_financial_figure(ev.amount_text)
    except ValueError:
        return None

    rule = fx_rules.get(target.fx_version)
    declared_currency = ev.currency.strip().upper()
    declared_scale = ev.scale.strip().lower()
    if declared_currency or declared_scale:
        currency = declared_currency or "CNY"
        scale = declared_scale or "unit"
        if rule is not None:
            scale_mult = rule.scale_multipliers.get(scale, target.scale_factor) * parsed.suffix_multiplier
            fx_rate = rule.rates_to_base.get(currency, target.fx_rate)
        else:
            scale_mult = target.scale_factor * parsed.suffix_multiplier
            fx_rate = target.fx_rate
    else:
        # The disclosure restates the same line in the same units as the committed
        # metric: reuse the target's effective scale factor and FX rate.
        scale_mult = target.scale_factor * parsed.suffix_multiplier
        fx_rate = target.fx_rate

    ev_exact = (parsed.amount * scale_mult * fx_rate).quantize(_QUANT_4, rounding=ROUND_HALF_EVEN)
    allowance = base_tolerance
    allowance += rounding_half_width(target.raw_amount, target.scale_factor, target.fx_rate)
    allowance += rounding_half_width(parsed.amount, scale_mult, fx_rate)
    return abs(ev_exact - target.exact_amount) <= allowance


def _match_basis(
    ev: DisclosureEvidenceRecord,
    rule_name: str,
    required_codes: tuple[str, ...],
    group_by_code: Mapping[str, SheetMetricInput],
    fx_rules: Mapping[str, FxRuleVersion],
    base_tolerance: Decimal,
    policy: SheetPolicy,
    snapshot_version: int,
) -> tuple[EvidenceBasis, set[str]] | None:
    ev_code = ev.metric_code.strip().upper()
    ev_rule = ev.rule_name.strip().upper()
    rule_hit = bool(ev_rule) and (
        ev_rule == rule_name
        or ev_rule.endswith(":" + rule_name)
        or ev_rule == rule_name.replace("_EQUATION", "")
    )
    code_hit = bool(ev_code) and ev_code in required_codes
    if not rule_hit and not code_hit:
        return None
    if rule_hit and not policy.allow_rule_level_basis:
        rule_hit = False
        if not code_hit:
            return None

    consistent: bool | None = None
    if code_hit:
        consistent = _evidence_amount_consistency(
            ev, group_by_code.get(ev_code), fx_rules, base_tolerance
        )
    if consistent is False:
        # A basis whose attested figure contradicts the committed metric beyond
        # rounding tolerance cannot testify for the conclusion.
        return None

    if rule_hit and policy.allow_rule_level_basis:
        covered = set(required_codes)
        match_type = "rule" if not code_hit else "metric_code"
    else:
        covered = {ev_code}
        match_type = "metric_code"

    basis = EvidenceBasis(
        evidence_id=ev.evidence_id or f"auto-seq-{ev.seq}",
        period=ev.period,
        section=ev.section,
        metric_code=ev_code,
        rule_name=ev_rule or rule_name,
        source=ev.source,
        title=ev.title,
        amount_text=ev.amount_text,
        currency=ev.currency,
        scale=ev.scale,
        note=ev.note,
        evidence_version=ev.sheet_version if ev.sheet_version > 0 else snapshot_version,
        match_type=match_type,
        amount_consistent=consistent,
    )
    return basis, covered


def _canonical_digest(
    filing_id: str,
    sheet_version: int,
    conclusions: list[ReconciliationConclusion],
    evidence: list[DisclosureEvidenceRecord],
) -> str:
    conclusion_payload = [
        {
            "conclusion_id": c.conclusion_id,
            "period": c.period,
            "section": c.section,
            "rule": c.rule_name,
            "identity_passed": c.identity_passed,
            "delta": c.delta,
            "tolerance": c.tolerance,
            "status": c.status.value,
            "missing": list(c.missing_codes),
            "basis": sorted(
                (b.evidence_id, b.evidence_version, b.match_type, b.amount_consistent)
                for b in c.basis
            ),
        }
        for c in sorted(conclusions, key=lambda c: c.conclusion_id)
    ]
    evidence_payload = sorted(
        (
            e.evidence_id or f"seq{e.seq}",
            e.period,
            e.section,
            e.metric_code,
            e.rule_name,
            e.source,
            e.amount_text,
            e.sheet_version,
        )
        for e in evidence
    )
    canonical = json.dumps(
        {
            "filing_id": filing_id,
            "sheet_version": sheet_version,
            "conclusions": conclusion_payload,
            "evidence": evidence_payload,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def build_reconciliation_sheet(
    *,
    filing_id: str,
    metrics: list[SheetMetricInput],
    evidence: list[DisclosureEvidenceRecord],
    sheet_version: int,
    generated_at_ms: int | None = None,
    policy: SheetPolicy | None = None,
    fx_rules: Mapping[str, FxRuleVersion] | None = None,
    tolerance_by_fx: Mapping[str, Decimal] | None = None,
) -> ReconciliationSheet:
    """Derive the immutable-at-``sheet_version`` reconciliation sheet."""
    policy = policy or SheetPolicy()
    fx_rules = fx_rules or {}
    tolerance_by_fx = tolerance_by_fx or {}
    generated_at_ms = generated_at_ms or _now_ms()

    groups: dict[tuple[int, str, str], list[SheetMetricInput]] = {}
    for metric in metrics:
        if metric.row_seq <= 0 or metric.emit_mode == "early_standalone":
            continue
        groups.setdefault((metric.row_seq, metric.period, metric.section), []).append(metric)

    conclusions: list[ReconciliationConclusion] = []
    used_evidence_keys: set[tuple[int, str]] = set()
    linked_targets: list[tuple[str, str, str, str]] = []  # (period, section, code/rule, rule_name)

    for row_seq, period, section in sorted(groups.keys(), key=lambda k: (k[0], k[1], k[2])):
        group = groups[(row_seq, period, section)]
        group_by_code = {m.metric_code: m for m in group}
        amounts = {m.metric_code: m.exact_amount for m in group}
        half_widths = {
            m.metric_code: rounding_half_width(m.raw_amount, m.scale_factor, m.fx_rate)
            for m in group
        }
        fx_version = group[0].fx_version if group else ""
        base_tolerance = tolerance_by_fx.get(fx_version, Decimal("0.01"))
        if fx_version in fx_rules:
            base_tolerance = fx_rules[fx_version].identity_tolerance

        checks = evaluate_identity_rules(
            section=section,
            amounts=amounts,
            half_widths=half_widths,
            base_tolerance=base_tolerance,
            rounding_tolerance_enabled=policy.rounding_tolerance_enabled,
        )

        for check in checks:
            spec = RULE_BY_NAME.get(check.rule_name)
            required_codes = spec.required_codes if spec else tuple(sorted(amounts))
            conclusion_id = f"{filing_id}:row{row_seq}:{check.rule_name}"

            basis_list: list[EvidenceBasis] = []
            covered: set[str] = set()
            for ev_index, ev in enumerate(evidence):
                if policy.strict_scope and (ev.period != period or ev.section != section):
                    continue
                match = _match_basis(
                    ev=ev,
                    rule_name=check.rule_name,
                    required_codes=required_codes,
                    group_by_code=group_by_code,
                    fx_rules=fx_rules,
                    base_tolerance=base_tolerance,
                    policy=policy,
                    snapshot_version=sheet_version,
                )
                if match is None:
                    continue
                basis, covered_codes = match
                basis_list.append(basis)
                covered.update(covered_codes)
                used_evidence_keys.add((ev.seq, ev.evidence_id))
                linked_targets.append((period, section, ev.metric_code, ev.rule_name or check.rule_name))

            # Stable basis ordering: evidence sequence then evidence id.
            basis_list.sort(key=lambda b: (b.evidence_version, b.evidence_id, b.match_type))

            missing = tuple(code for code in required_codes if code not in covered)
            identity_passed = bool(check.passed)

            blockers: list[str] = []
            if not identity_passed:
                blockers.append(
                    f"{PENDING_REASON_IDENTITY}:{check.rule_name} delta={check.delta} tol={check.tolerance}"
                )
            if missing:
                blockers.extend(f"{PENDING_REASON_MISSING_EVIDENCE}:{code}" for code in missing)

            if identity_passed and not missing:
                status = VerificationStatus.VERIFIED
                reason_zh = (
                    f"勾稽 {check.rule_name} 在舍入容差 {check.tolerance} 内成立，"
                    f"且 {len(basis_list)} 条同期间同章节披露依据齐备，结论已核实可发布。"
                )
            elif not identity_passed:
                status = VerificationStatus.PENDING
                reason_zh = (
                    f"勾稽 {check.rule_name} 差异 {check.delta} 超出容差 {check.tolerance}，"
                    "结论待核，暂不发布。"
                )
            else:
                status = VerificationStatus.PENDING
                reason_zh = (
                    f"结论待核：勾稽 {check.rule_name} 已通过舍入校验，但同期间同章节附注依据未齐，"
                    f"缺证项目：{', '.join(missing)}；跨章节/跨期金额凑平不能作证，补齐同范围披露后方可发布。"
                )

            conclusions.append(
                ReconciliationConclusion(
                    conclusion_id=conclusion_id,
                    filing_id=filing_id,
                    row_seq=row_seq,
                    period=period,
                    section=section,
                    rule_name=check.rule_name,
                    rule_label_zh=spec.label_zh if spec else check.rule_name,
                    required_codes=required_codes,
                    identity_checks=tuple(c.to_dict() for c in checks),
                    identity_passed=identity_passed,
                    delta=str(check.delta),
                    tolerance=str(check.tolerance),
                    status=status,
                    basis=tuple(basis_list),
                    missing_codes=missing,
                    blockers=tuple(blockers),
                    decision_reason_zh=reason_zh,
                    sheet_version=sheet_version,
                )
            )

    # Classify evidence that never became a basis.
    conclusion_targets: list[ReconciliationConclusion] = conclusions
    unlinked: list[dict[str, Any]] = []
    cross_scope: list[dict[str, Any]] = []
    for ev_index, ev in enumerate(evidence):
        key = (ev.seq, ev.evidence_id)
        if key in used_evidence_keys:
            continue
        ev_dict = ev.to_dict()
        target_code = ev.metric_code.strip().upper()
        target_rule = ev.rule_name.strip().upper()
        matching = [
            c
            for c in conclusion_targets
            if (target_code and target_code in c.required_codes)
            or (
                target_rule
                and (
                    target_rule == c.rule_name
                    or target_rule.endswith(":" + c.rule_name)
                )
            )
        ]
        if matching:
            target = matching[0]
            if (ev.period, ev.section) != (target.period, target.section):
                ev_dict.update(
                    {
                        "rejection_reason": "CROSS_SCOPE_NOT_EVIDENCE",
                        "reason_zh": (
                            f"证据位于 {ev.period}/{ev.section}，结论要求 "
                            f"{target.period}/{target.section}；跨章节或跨期金额凑平不能作证。"
                        ),
                        "evidence_scope": {"period": ev.period, "section": ev.section},
                        "target_scope": {"period": target.period, "section": target.section},
                        "target_conclusion_id": target.conclusion_id,
                    }
                )
                cross_scope.append(ev_dict)
                continue
            ev_dict.update(
                {
                    "rejection_reason": "CONTRADICTORY_OR_UNMATCHED_BASIS",
                    "reason_zh": "同范围证据的金额与已核实指标不一致（超出舍入容差）或未指向所需项目。",
                }
            )
        else:
            ev_dict.update(
                {
                    "rejection_reason": "NO_MATCHING_CONCLUSION",
                    "reason_zh": "该披露依据未指向本财报任何已入库勾稽结论所需的指标或规则。",
                }
            )
        unlinked.append(ev_dict)

    digest = _canonical_digest(filing_id, sheet_version, conclusions, evidence)
    return ReconciliationSheet(
        filing_id=filing_id,
        sheet_version=sheet_version,
        generated_at_ms=generated_at_ms,
        conclusions=tuple(conclusions),
        evidence=tuple(ev.to_dict() for ev in evidence),
        unlinked_evidence=tuple(unlinked),
        cross_scope_evidence=tuple(cross_scope),
        policy=policy,
        digest_sha256=digest,
    )


# ---------------------------------------------------------------------------
# DB-backed versioned service
# ---------------------------------------------------------------------------


class ReconciliationSheetService:
    """Persistence + consistent snapshot assembly for reconciliation sheets."""

    def __init__(self, db: ResearchDatabase, policy: SheetPolicy | None = None) -> None:
        self._db = db
        self._policy = policy or SheetPolicy()
        self._auto_ids = itertools.count(1)

    @property
    def db(self) -> ResearchDatabase:
        return self._db

    def append_evidence(
        self,
        filing_id: str,
        payload: Any,
        *,
        reason: str = "supplement",
    ) -> dict[str, Any]:
        records = normalize_evidence_payload(payload, filing_id)
        return self.append_records(filing_id, records, reason=reason)

    def append_records(
        self,
        filing_id: str,
        records: list[DisclosureEvidenceRecord] | tuple[DisclosureEvidenceRecord, ...],
        *,
        reason: str = "supplement",
    ) -> dict[str, Any]:
        prepared: list[DisclosureEvidenceRecord] = []
        for rec in records:
            if not rec.evidence_id:
                rec = replace(rec, evidence_id=f"EV-AUTO-{next(self._auto_ids):08d}")
            prepared.append(rec)
        version, inserted, duplicates = self._db.append_evidence_batch(
            filing_id, prepared, reason=reason
        )
        return {
            "filing_id": filing_id,
            "sheet_version": version,
            "version": version,
            "accepted": inserted,
            "inserted": inserted,
            "duplicates": duplicates,
            "evidence_count": len(prepared),
            "reason": reason,
        }

    def build_sheet(
        self,
        filing_id: str,
        at_version: int | None = None,
    ) -> ReconciliationSheet:
        snapshot = self._db.load_reconciliation_snapshot(filing_id, at_version)
        fx_rules = {rule.version_id: rule for rule in self._db.list_fx_versions()}
        metrics = [metric_input_from_record(rec, fx_rules) for rec in snapshot["metrics"]]
        evidence = list(snapshot["evidence"])  # type: ignore[arg-type]
        return build_reconciliation_sheet(
            filing_id=filing_id,
            metrics=metrics,
            evidence=evidence,
            sheet_version=int(snapshot["sheet_version"]),
            policy=self._policy,
            fx_rules=fx_rules,
        )

    def get_sheet_dict(self, filing_id: str, at_version: int | None = None) -> dict[str, Any]:
        return self.build_sheet(filing_id, at_version).to_dict()

    def publish_sheet(
        self,
        filing_id: str,
        at_version: int | None = None,
        publisher: str = "research",
    ) -> dict[str, Any]:
        sheet = self.build_sheet(filing_id, at_version)
        publication = self._db.record_sheet_publication(
            filing_id=filing_id,
            sheet_version=sheet.sheet_version,
            digest_sha256=sheet.digest_sha256,
            publisher=publisher,
        )
        return {"publication": publication.to_dict(), "sheet": sheet.to_dict()}


# Descriptive aliases for callers/tests that prefer shorter domain names.
build_reconciliation = build_reconciliation_sheet
build_sheet = build_reconciliation_sheet
