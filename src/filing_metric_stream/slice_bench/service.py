from __future__ import annotations

from collections import Counter
from decimal import Decimal
import hashlib
import json
import random
import time
import tracemalloc

from filing_metric_stream.anomalous_rows import AnomalousRowsBay, AnomalyErrorCode
from filing_metric_stream.figure_lexer import IncrementalFigureLexer
from filing_metric_stream.fx_unit_guard import FxUnitGuard
from filing_metric_stream.metric_fsm import FinancialMetricFSM, FsmEventKind
from filing_metric_stream.reconciliation import (
    EvidenceStreamExtractor,
    SheetMetricInput,
    SheetPolicy,
    build_reconciliation_sheet,
)
from filing_metric_stream.research_db.contracts import FxRuleVersion
from filing_metric_stream.unicode_join import IncrementalUtf8Joiner

from .contracts import (
    BenchMetrics,
    CutEquivalenceReport,
    FuzzCaseResult,
    FuzzReport,
    RunSignature,
)

DEFAULT_BENCH_FX_RULE = FxRuleVersion(
    version_id="fx-bench-v1",
    revision=1,
    base_currency="CNY",
    rates_to_base={
        "CNY": Decimal("1.000000"),
        "USD": Decimal("7.245000"),
        "HKD": Decimal("0.931000"),
    },
    scale_multipliers={
        "unit": Decimal("1"),
        "thousand": Decimal("1000"),
        "million": Decimal("1000000"),
        "billion": Decimal("1000000000"),
    },
    identity_tolerance=Decimal("0.01"),
    is_active=True,
)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def _coerce_error_code(code_str: str) -> AnomalyErrorCode:
    try:
        return AnomalyErrorCode(code_str)
    except ValueError:
        return AnomalyErrorCode.MALFORMED_TAG


class SliceBenchSuite:
    """Cut-invariance verifier, streaming throughput/memory benchmarker, and adversarial fuzzer."""

    def __init__(self, fx_rule: FxRuleVersion | None = None) -> None:
        self._fx_rule = fx_rule or DEFAULT_BENCH_FX_RULE

    def execute_chunks(
        self,
        chunks: list[bytes],
        cut_mode: str,
        fx_rule: FxRuleVersion | None = None,
    ) -> RunSignature:
        rule = fx_rule or self._fx_rule
        joiner = IncrementalUtf8Joiner()
        lexer = IncrementalFigureLexer()
        fsm = FinancialMetricFSM(filing_id=f"bench-{cut_mode}", fx_rule=rule)
        guard = FxUnitGuard()
        bay = AnomalousRowsBay()
        evidence_extractor = EvidenceStreamExtractor(f"bench-{cut_mode}")

        metrics_out: list[tuple[int, str, str, str, str]] = []
        anomalies_out: list[str] = []
        run_metrics: list = []
        evidence_records: list = []

        for idx, chunk in enumerate(chunks):
            is_last = idx == len(chunks) - 1
            span = joiner.feed(chunk, final=is_last)
            for issue in span.issues:
                code = _coerce_error_code(issue.code.value)
                bay.quarantine(
                    filing_id=f"bench-{cut_mode}",
                    row_seq=0,
                    error_code=code,
                    detail=issue.message,
                    raw_snippet=issue.raw_hex,
                    byte_offset=issue.byte_offset,
                    fx_version=rule.version_id,
                )
                anomalies_out.append(code.value)

            tokens = lexer.feed_span(span, final=is_last)
            evidence_records.extend(evidence_extractor.feed_tokens(tokens, final=is_last))
            events = fsm.feed_tokens(tokens, final=is_last)
            for ev in events:
                if ev.kind == FsmEventKind.FSM_ERROR and ev.error is not None:
                    code = _coerce_error_code(ev.error.error_code)
                    bay.quarantine(
                        filing_id=ev.error.filing_id,
                        row_seq=ev.error.row_seq,
                        error_code=code,
                        detail=ev.error.detail,
                        raw_snippet=ev.error.raw_snippet,
                        byte_offset=ev.error.offset,
                        fx_version=rule.version_id,
                    )
                    anomalies_out.append(code.value)
                elif ev.kind == FsmEventKind.STANDALONE_METRIC and ev.standalone_metric is not None:
                    dec = guard.evaluate_standalone(ev.standalone_metric, rule, rule)
                    if dec.accepted:
                        run_metrics.extend(dec.metrics)
                        for m in dec.metrics:
                            metrics_out.append(
                                (m.row_seq, m.period, m.metric_code, m.base_currency, str(m.normalized_amount))
                            )
                    elif dec.rejection_code is not None:
                        bay.quarantine(
                            filing_id=ev.standalone_metric.filing_id,
                            row_seq=ev.standalone_metric.row_seq,
                            error_code=dec.rejection_code,
                            detail=dec.rejection_detail,
                            raw_snippet=dec.raw_snippet,
                            byte_offset=dec.offset,
                            fx_version=rule.version_id,
                        )
                        anomalies_out.append(dec.rejection_code.value)
                elif ev.kind == FsmEventKind.TABLE_ROW_COMPLETE and ev.table_row is not None:
                    dec = guard.evaluate_table_row(ev.table_row, rule, rule)
                    if dec.accepted:
                        bay.mark_healthy_row(ev.table_row.filing_id)
                        run_metrics.extend(dec.metrics)
                        for m in dec.metrics:
                            metrics_out.append(
                                (m.row_seq, m.period, m.metric_code, m.base_currency, str(m.normalized_amount))
                            )
                    elif dec.rejection_code is not None:
                        bay.quarantine(
                            filing_id=ev.table_row.filing_id,
                            row_seq=ev.table_row.row_seq,
                            error_code=dec.rejection_code,
                            detail=dec.rejection_detail,
                            raw_snippet=dec.raw_snippet,
                            byte_offset=dec.offset,
                            fx_version=rule.version_id,
                        )
                        anomalies_out.append(dec.rejection_code.value)

        sheet_inputs = [
            SheetMetricInput(
                filing_id=m.filing_id,
                row_seq=m.row_seq,
                period=m.period,
                section=m.section,
                metric_code=m.metric_code,
                exact_amount=m.exact_amount,
                raw_amount=m.raw_amount,
                scale_factor=m.scale_multiplier_applied,
                fx_rate=m.fx_rate_applied,
                fx_version=m.fx_version,
                emit_mode=m.emit_mode.value,
            )
            for m in run_metrics
        ]
        sheet_version = 1 if evidence_records else 0
        sheet = build_reconciliation_sheet(
            filing_id="bench-cut-signature",
            metrics=sheet_inputs,
            evidence=evidence_records,
            sheet_version=sheet_version,
            generated_at_ms=0,
            policy=SheetPolicy(),
            fx_rules={rule.version_id: rule},
            tolerance_by_fx={rule.version_id: rule.identity_tolerance},
        )
        # Mode-neutral conclusion projection: the per-run ``bench-<cut_mode>``
        # filing label must not enter the cut-equivalence digest.
        conclusion_tuples = tuple(
            (
                c.row_seq,
                c.period,
                c.section,
                c.rule_name,
                c.status.value,
                c.identity_passed,
                str(c.delta),
                str(c.tolerance),
                tuple(c.missing_codes),
                tuple(
                    (b.evidence_id, b.evidence_version, b.match_type, b.amount_consistent)
                    for b in c.basis
                ),
            )
            for c in sheet.conclusions
        )

        canonical = json.dumps(
            {
                "metrics": metrics_out,
                "anomalies": anomalies_out,
                "conclusions": list(conclusion_tuples),
            },
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        digest = hashlib.sha256(canonical).hexdigest()

        return RunSignature(
            cut_mode=cut_mode,
            chunk_count=len(chunks),
            metric_tuples=tuple(metrics_out),
            anomaly_codes=tuple(anomalies_out),
            digest_sha256=digest,
            conclusion_tuples=conclusion_tuples,
            sheet_digest_sha256=sheet.digest_sha256,
        )

    def random_cut_bytes(self, payload: bytes, rng: random.Random, max_piece: int = 13) -> list[bytes]:
        if not payload:
            return [b""]
        cuts: list[bytes] = []
        pos = 0
        n = len(payload)
        while pos < n:
            step = rng.randint(1, max(1, min(max_piece, n - pos)))
            cuts.append(payload[pos : pos + step])
            pos += step
        return cuts

    def verify_cut_equivalence(
        self,
        payload: bytes,
        seed: int = 202611,
        random_trials: int = 8,
        fx_rule: FxRuleVersion | None = None,
    ) -> CutEquivalenceReport:
        whole_sig = self.execute_chunks([payload], cut_mode="whole", fx_rule=fx_rule)
        one_byte_chunks = [payload[i : i + 1] for i in range(len(payload))] or [b""]
        one_byte_sig = self.execute_chunks(one_byte_chunks, cut_mode="1byte", fx_rule=fx_rule)

        mismatches: list[str] = []
        if one_byte_sig.digest_sha256 != whole_sig.digest_sha256:
            mismatches.append("1byte")

        rng = random.Random(seed)
        for trial in range(random_trials):
            rand_chunks = self.random_cut_bytes(payload, rng, max_piece=17)
            sig = self.execute_chunks(rand_chunks, cut_mode=f"random_{trial}", fx_rule=fx_rule)
            if sig.digest_sha256 != whole_sig.digest_sha256:
                mismatches.append(f"random_{trial}")

        return CutEquivalenceReport(
            equivalent=len(mismatches) == 0,
            payload_bytes=len(payload),
            whole_digest=whole_sig.digest_sha256,
            one_byte_digest=one_byte_sig.digest_sha256,
            random_trials=random_trials,
            mismatched_modes=tuple(mismatches),
            metric_count=len(whole_sig.metric_tuples),
            anomaly_count=len(whole_sig.anomaly_codes),
            conclusion_count=len(whole_sig.conclusion_tuples),
            whole_sheet_digest=whole_sig.sheet_digest_sha256,
            one_byte_sheet_digest=one_byte_sig.sheet_digest_sha256,
        )

    def generate_synthetic_filing_row(self, index: int) -> bytes:
        currencies = ("CNY", "USD", "HKD")
        symbols = {"CNY": "¥", "USD": "$", "HKD": "HK$"}
        scales = ("thousand", "million")
        cur = currencies[index % len(currencies)]
        sym = symbols[cur]
        scale = scales[index % len(scales)]
        period = f"2025Q{(index % 4) + 1}"

        if index % 3 == 0:
            liab = 1000 + (index % 500)
            eq = 2500 + (index % 700)
            assets = liab + eq
            text = (
                f"附注{index}：资产负债表数据。\n"
                f'<table_row period="{period}" section="balance_sheet" currency="{cur}" scale="{scale}">'
                f'<metric code="ASSETS" currency="{cur}" scale="{scale}">{sym}{assets:,}.50</metric>'
                f'<metric code="LIABILITIES" currency="{cur}" scale="{scale}">{sym}{liab:,}.25</metric>'
                f'<metric code="EQUITY" currency="{cur}" scale="{scale}">{sym}{eq:,}.25</metric>'
                f"</table_row>\n"
            )
        elif index % 3 == 1:
            rev = 8000 + (index % 900)
            cost = 3200 + (index % 400)
            gp = rev - cost
            text = (
                f"附注{index}：合并利润表摘要。\n"
                f'<table_row period="{period}" section="income_statement" currency="{cur}" scale="{scale}">'
                f'<metric code="REVENUE" currency="{cur}" scale="{scale}">{sym}{rev:,}.00</metric>'
                f'<metric code="COST" currency="{cur}" scale="{scale}">({cost:,}.00)</metric>'
                f'<metric code="GROSS_PROFIT" currency="{cur}" scale="{scale}">{sym}{gp:,}.00</metric>'
                f"</table_row>\n"
            )
        else:
            op = 4500 + (index % 600)
            capex = 900 + (index % 200)
            fcf = op - capex
            text = (
                f"附注{index}：现金流量表。\n"
                f'<table_row period="{period}" section="cash_flow" currency="{cur}" scale="{scale}">'
                f'<metric code="OPERATING_CASH" currency="{cur}" scale="{scale}">{sym}{op:,}.00</metric>'
                f'<metric code="CAPEX" currency="{cur}" scale="{scale}">({capex:,}.00)</metric>'
                f'<metric code="FREE_CASH_FLOW" currency="{cur}" scale="{scale}">{sym}{fcf:,}.00</metric>'
                f"</table_row>\n"
            )
        return text.encode("utf-8")

    def run_throughput_benchmark(
        self,
        items: int = 1500,
        chunk_size: int = 512,
        fx_rule: FxRuleVersion | None = None,
    ) -> BenchMetrics:
        if items <= 0:
            raise ValueError("items must be positive")
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        rule = fx_rule or self._fx_rule

        joiner = IncrementalUtf8Joiner()
        lexer = IncrementalFigureLexer()
        fsm = FinancialMetricFSM(filing_id="bench-throughput", fx_rule=rule)
        guard = FxUnitGuard()

        rows_processed = 0
        metrics_emitted = 0
        anomalies = 0
        total_bytes = 0
        chunk_latencies_ms: list[float] = []
        pending = bytearray()

        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()
        start_ns = time.perf_counter_ns()

        for i in range(items):
            row_bytes = self.generate_synthetic_filing_row(i)
            pending.extend(row_bytes)
            total_bytes += len(row_bytes)

            while len(pending) >= chunk_size:
                chunk = bytes(pending[:chunk_size])
                del pending[:chunk_size]
                c_start = time.perf_counter_ns()
                span = joiner.feed(chunk, final=False)
                tokens = lexer.feed_span(span, final=False)
                events = fsm.feed_tokens(tokens, final=False)
                for ev in events:
                    if ev.kind == FsmEventKind.TABLE_ROW_COMPLETE and ev.table_row is not None:
                        dec = guard.evaluate_table_row(ev.table_row, rule, rule)
                        rows_processed += 1
                        if dec.accepted:
                            metrics_emitted += len(dec.metrics)
                        else:
                            anomalies += 1
                    elif ev.kind == FsmEventKind.FSM_ERROR:
                        anomalies += 1
                chunk_latencies_ms.append((time.perf_counter_ns() - c_start) / 1_000_000.0)

        # Finalize remaining bytes
        c_start = time.perf_counter_ns()
        tail = bytes(pending)
        pending.clear()
        span = joiner.feed(tail, final=True)
        tokens = lexer.feed_span(span, final=True)
        events = fsm.feed_tokens(tokens, final=True)
        for ev in events:
            if ev.kind == FsmEventKind.TABLE_ROW_COMPLETE and ev.table_row is not None:
                dec = guard.evaluate_table_row(ev.table_row, rule, rule)
                rows_processed += 1
                if dec.accepted:
                    metrics_emitted += len(dec.metrics)
                else:
                    anomalies += 1
            elif ev.kind == FsmEventKind.FSM_ERROR:
                anomalies += 1
        chunk_latencies_ms.append((time.perf_counter_ns() - c_start) / 1_000_000.0)

        elapsed_ms = max(0.001, (time.perf_counter_ns() - start_ns) / 1_000_000.0)
        _, peak_mem = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()

        sorted_lat = sorted(chunk_latencies_ms)
        return BenchMetrics(
            rows_requested=items,
            rows_processed=rows_processed,
            metrics_emitted=metrics_emitted,
            anomalies_quarantined=anomalies,
            total_bytes=total_bytes,
            chunk_size=chunk_size,
            chunk_count=len(chunk_latencies_ms),
            elapsed_ms=elapsed_ms,
            rows_per_sec=(rows_processed / elapsed_ms) * 1000.0,
            metrics_per_sec=(metrics_emitted / elapsed_ms) * 1000.0,
            p50_chunk_ms=_percentile(sorted_lat, 50.0),
            p95_chunk_ms=_percentile(sorted_lat, 95.0),
            p99_chunk_ms=_percentile(sorted_lat, 99.0),
            peak_memory_bytes=peak_mem,
            bytes_per_row_overhead=peak_mem / max(1, items),
        )

    def run_adversarial_fuzz(self, seed: int = 202611, random_trials: int = 6) -> FuzzReport:
        adversarial_corpus: list[tuple[str, bytes, bool]] = [
            (
                "bom_multibyte_symbols",
                b"\xef\xbb\xbf"
                + (
                    '附注：¥与€及亿万字符。\n'
                    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="unit">'
                    '<metric code="ASSETS" currency="CNY" scale="unit">¥12.50亿</metric>'
                    '<metric code="LIABILITIES" currency="CNY" scale="unit">¥4.50亿</metric>'
                    '<metric code="EQUITY" currency="CNY" scale="unit">¥80,000万</metric>'
                    "</table_row>"
                ).encode("utf-8"),
                False,
            ),
            (
                "invalid_utf8_recovery",
                (
                    b"bad-\xff\xfe-utf8\n"
                    + '<table_row period="2025Q4" section="income_statement" currency="USD" scale="thousand">'
                    '<metric code="REVENUE" currency="USD" scale="thousand">$500.00</metric>'
                    '<metric code="COST" currency="USD" scale="thousand">(200.00)</metric>'
                    '<metric code="GROSS_PROFIT" currency="USD" scale="thousand">$300.00</metric>'
                    "</table_row>"
                .encode("utf-8")
                ),
                True,
            ),
            (
                "deep_nesting_dos",
                (
                    "<filing><statement><section><footnote><div><table_row period=\"2025Q4\">"
                    "<metric code=\"ASSETS\" currency=\"CNY\" scale=\"million\">100</metric>"
                    "</table_row></div></footnote></section></statement></filing>\n"
                    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
                    '<metric code="ASSETS" currency="CNY" scale="million">100.00</metric>'
                    '<metric code="LIABILITIES" currency="CNY" scale="million">40.00</metric>'
                    '<metric code="EQUITY" currency="CNY" scale="million">60.00</metric>'
                    "</table_row>"
                ).encode("utf-8"),
                True,
            ),
            (
                "unclosed_metric_and_resync",
                (
                    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
                    '<metric code="ASSETS" currency="CNY" scale="million">500.00'
                    "</table_row>\n"
                    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
                    '<metric code="ASSETS" currency="CNY" scale="million">200.00</metric>'
                    '<metric code="LIABILITIES" currency="CNY" scale="million">80.00</metric>'
                    '<metric code="EQUITY" currency="CNY" scale="million">120.00</metric>'
                    "</table_row>"
                ).encode("utf-8"),
                True,
            ),
            (
                "currency_symbol_conflict",
                (
                    '<table_row period="2025Q4" section="income_statement" currency="CNY" scale="million">'
                    '<metric code="REVENUE" currency="CNY" scale="million">$1,000.00</metric>'
                    '<metric code="COST" currency="CNY" scale="million">(400.00)</metric>'
                    '<metric code="GROSS_PROFIT" currency="CNY" scale="million">¥600.00</metric>'
                    "</table_row>"
                ).encode("utf-8"),
                True,
            ),
            (
                "broken_accounting_identity",
                (
                    '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
                    '<metric code="ASSETS" currency="CNY" scale="million">1,000.00</metric>'
                    '<metric code="LIABILITIES" currency="CNY" scale="million">700.00</metric>'
                    '<metric code="EQUITY" currency="CNY" scale="million">250.00</metric>'
                    "</table_row>"
                ).encode("utf-8"),
                True,
            ),
            (
                "truncated_eof_row",
                (
                    '<table_row period="2025Q4" section="cash_flow" currency="HKD" scale="thousand">'
                    '<metric code="OPERATING_CASH" currency="HKD" scale="thousand">HK$500.00</metric>'
                    '<metric code="CAPEX" currency="HKD" scale="thousand">(120.'
                ).encode("utf-8"),
                True,
            ),
            (
                "escaped_quotes_and_double_scale",
                (
                    '<table_row period="2025Q4" note="restated \\"audit\\" figure" currency="CNY" scale="million">'
                    '<metric code="REVENUE" currency="CNY" scale="million">120万</metric>'
                    "</table_row>"
                ).encode("utf-8"),
                True,
            ),
        ]

        results: list[FuzzCaseResult] = []
        hist: Counter[str] = Counter()
        total_quarantined = 0
        all_equiv = True

        for idx, (name, payload, expect_anomaly) in enumerate(adversarial_corpus):
            eq_report = self.verify_cut_equivalence(
                payload=payload,
                seed=seed + idx * 31,
                random_trials=random_trials,
            )
            whole_sig = self.execute_chunks([payload], cut_mode=f"fuzz_{name}")
            codes = whole_sig.anomaly_codes
            hist.update(codes)
            total_quarantined += len(codes)
            if not eq_report.equivalent:
                all_equiv = False
            passed = eq_report.equivalent and (len(codes) > 0 if expect_anomaly else len(codes) == 0)
            results.append(
                FuzzCaseResult(
                    case_name=name,
                    passed=passed,
                    cut_equivalent=eq_report.equivalent,
                    metrics_committed=len(whole_sig.metric_tuples),
                    quarantined_count=len(codes),
                    error_codes=codes,
                )
            )

        return FuzzReport(
            seed=seed,
            total_cases=len(results),
            passed_cases=sum(1 for r in results if r.passed),
            all_cut_equivalent=all_equiv,
            total_quarantined=total_quarantined,
            error_code_histogram=dict(hist),
            cases=tuple(results),
        )
