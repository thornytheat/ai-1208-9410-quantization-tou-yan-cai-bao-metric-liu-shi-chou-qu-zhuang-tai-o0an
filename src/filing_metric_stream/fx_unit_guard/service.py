from __future__ import annotations

from decimal import Decimal, ROUND_HALF_EVEN

from filing_metric_stream.anomalous_rows.contracts import AnomalyErrorCode
from filing_metric_stream.figure_lexer.service import parse_financial_figure
from filing_metric_stream.metric_fsm.contracts import RawMetricItem, RawTableRow
from filing_metric_stream.research_db.contracts import FxRuleVersion

from .contracts import (
    EmitMode,
    GuardConfig,
    GuardDecision,
    IdentityCheckResult,
    NormalizedMetric,
)


class FxUnitGuard:
    """Decimal FX/scale normalizer, early-emit vs row-buffer arbiter, and accounting identity checker."""

    def __init__(self, config: GuardConfig | None = None) -> None:
        self._config = config or GuardConfig()
        self._quant = Decimal(self._config.quantize_dp)
        self._check_quant = Decimal(self._config.check_dp)

    def evaluate_standalone(
        self,
        item: RawMetricItem,
        bound_rule: FxRuleVersion,
        active_rule: FxRuleVersion,
    ) -> GuardDecision:
        if item.fx_version != active_rule.version_id or bound_rule.version_id != active_rule.version_id:
            return GuardDecision(
                accepted=False,
                emit_mode=EmitMode.QUARANTINED,
                rejection_code=AnomalyErrorCode.STALE_FX_VERSION,
                rejection_detail=(
                    f"Standalone metric {item.code} bound to {item.fx_version}, "
                    f"active FX version is {active_rule.version_id}"
                ),
                raw_snippet=f"{item.code}={item.raw_value_text}",
                offset=item.start_offset,
            )

        normalized, err_code, err_detail = self._normalize_item(
            item=item,
            rule=bound_rule,
            emit_mode=EmitMode.EARLY_STANDALONE,
            row_default_currency="",
        )
        if err_code is not None or normalized is None:
            return GuardDecision(
                accepted=False,
                emit_mode=EmitMode.QUARANTINED,
                rejection_code=err_code or AnomalyErrorCode.INVALID_NUMERIC_VALUE,
                rejection_detail=err_detail,
                raw_snippet=f"{item.code}={item.raw_value_text}",
                offset=item.start_offset,
            )

        return GuardDecision(
            accepted=True,
            emit_mode=EmitMode.EARLY_STANDALONE,
            metrics=(normalized,),
            identity_checks=(),
            offset=item.start_offset,
        )

    def evaluate_table_row(
        self,
        row: RawTableRow,
        bound_rule: FxRuleVersion,
        active_rule: FxRuleVersion,
    ) -> GuardDecision:
        if row.fx_version != active_rule.version_id or bound_rule.version_id != active_rule.version_id:
            return GuardDecision(
                accepted=False,
                emit_mode=EmitMode.QUARANTINED,
                rejection_code=AnomalyErrorCode.STALE_FX_VERSION,
                rejection_detail=(
                    f"Row {row.row_seq} bound to FX version {row.fx_version}, "
                    f"active version is {active_rule.version_id}"
                ),
                raw_snippet=f"row_seq={row.row_seq} period={row.period}",
                offset=row.start_offset,
            )

        if not row.metrics:
            return GuardDecision(
                accepted=True,
                emit_mode=EmitMode.BUFFERED_ROW,
                metrics=(),
                identity_checks=(),
                offset=row.start_offset,
            )

        normalized_items: list[NormalizedMetric] = []
        seen_codes: set[str] = set()
        for item in row.metrics:
            if item.code in seen_codes:
                return GuardDecision(
                    accepted=False,
                    emit_mode=EmitMode.QUARANTINED,
                    rejection_code=AnomalyErrorCode.IDENTITY_MISMATCH,
                    rejection_detail=f"Duplicate metric code {item.code} inside row {row.row_seq}",
                    raw_snippet=f"row_seq={row.row_seq} dup={item.code}",
                    offset=item.start_offset,
                )
            seen_codes.add(item.code)

            norm, err_code, err_detail = self._normalize_item(
                item=item,
                rule=bound_rule,
                emit_mode=EmitMode.BUFFERED_ROW,
                row_default_currency=row.default_currency,
            )
            if err_code is not None or norm is None:
                return GuardDecision(
                    accepted=False,
                    emit_mode=EmitMode.QUARANTINED,
                    rejection_code=err_code or AnomalyErrorCode.INVALID_NUMERIC_VALUE,
                    rejection_detail=err_detail,
                    raw_snippet=f"row_seq={row.row_seq} {item.code}={item.raw_value_text}",
                    offset=item.start_offset,
                )
            normalized_items.append(norm)

        identity_checks = self._verify_accounting_identities(
            section=row.section,
            metrics=normalized_items,
            tolerance=bound_rule.identity_tolerance,
        )
        failed = [chk for chk in identity_checks if not chk.passed]
        if failed:
            first = failed[0]
            return GuardDecision(
                accepted=False,
                emit_mode=EmitMode.QUARANTINED,
                metrics=(),
                identity_checks=tuple(identity_checks),
                rejection_code=AnomalyErrorCode.IDENTITY_MISMATCH,
                rejection_detail=(
                    f"Accounting identity {first.rule_name} failed on row {row.row_seq}: "
                    f"lhs={first.lhs_value} rhs={first.rhs_value} delta={first.delta} "
                    f"> tol={first.tolerance}"
                ),
                raw_snippet=f"row_seq={row.row_seq} section={row.section} rule={first.rule_name}",
                offset=row.start_offset,
            )

        return GuardDecision(
            accepted=True,
            emit_mode=EmitMode.BUFFERED_ROW,
            metrics=tuple(normalized_items),
            identity_checks=tuple(identity_checks),
            offset=row.start_offset,
        )

    def _normalize_item(
        self,
        item: RawMetricItem,
        rule: FxRuleVersion,
        emit_mode: EmitMode,
        row_default_currency: str,
    ) -> tuple[NormalizedMetric | None, AnomalyErrorCode | None, str]:
        currency = item.currency.strip().upper()
        scale = item.scale.strip().lower()

        if currency not in rule.rates_to_base:
            return (
                None,
                AnomalyErrorCode.UNSUPPORTED_CURRENCY,
                f"Currency {currency!r} is not defined in FX version {rule.version_id}",
            )

        if scale not in rule.scale_multipliers:
            return (
                None,
                AnomalyErrorCode.UNSUPPORTED_SCALE,
                f"Scale {scale!r} is not defined in FX version {rule.version_id}",
            )

        if (
            self._config.enforce_row_declared_currency
            and row_default_currency
            and currency != row_default_currency
        ):
            return (
                None,
                AnomalyErrorCode.CURRENCY_MISMATCH,
                f"Metric {item.code} currency {currency} conflicts with row currency {row_default_currency}",
            )

        try:
            parsed = parse_financial_figure(item.raw_value_text)
        except ValueError as exc:
            return None, AnomalyErrorCode.INVALID_NUMERIC_VALUE, str(exc)

        if (
            self._config.strict_currency_symbol_match
            and parsed.currency_hint is not None
            and parsed.currency_hint != currency
        ):
            return (
                None,
                AnomalyErrorCode.CURRENCY_MISMATCH,
                (
                    f"Currency prefix {parsed.currency_hint} on {item.raw_value_text!r} "
                    f"conflicts with declared currency={currency}"
                ),
            )

        if (
            self._config.reject_double_scale_suffix
            and parsed.suffix_multiplier != Decimal("1")
            and scale != "unit"
        ):
            return (
                None,
                AnomalyErrorCode.UNSUPPORTED_SCALE,
                (
                    f"Ambiguous double scale: Chinese suffix {parsed.suffix_scale!r} "
                    f"combined with explicit scale={scale!r}"
                ),
            )

        scale_mult = rule.scale_multipliers[scale] * parsed.suffix_multiplier
        fx_rate = rule.rates_to_base[currency]
        exact = (parsed.amount * scale_mult * fx_rate).quantize(
            self._check_quant, rounding=ROUND_HALF_EVEN
        )
        rounded = exact.quantize(self._quant, rounding=ROUND_HALF_EVEN)

        return (
            NormalizedMetric(
                filing_id=item.filing_id,
                row_seq=item.row_seq,
                period=item.period,
                section=item.section,
                metric_code=item.code,
                raw_currency=currency,
                raw_scale=scale,
                raw_amount=parsed.amount,
                base_currency=rule.base_currency,
                normalized_amount=rounded,
                exact_amount=exact,
                fx_rate_applied=fx_rate,
                scale_multiplier_applied=scale_mult,
                fx_version=rule.version_id,
                emit_mode=emit_mode,
            ),
            None,
            "",
        )

    def _verify_accounting_identities(
        self,
        section: str,
        metrics: list[NormalizedMetric],
        tolerance: Decimal,
    ) -> list[IdentityCheckResult]:
        by_code = {m.metric_code: m.exact_amount for m in metrics}
        results: list[IdentityCheckResult] = []

        # Rule 1: Balance sheet Assets = Liabilities + Equity
        if {"ASSETS", "LIABILITIES", "EQUITY"}.issubset(by_code):
            lhs = by_code["ASSETS"]
            rhs = by_code["LIABILITIES"] + by_code["EQUITY"]
            delta = abs(lhs - rhs)
            results.append(
                IdentityCheckResult(
                    rule_name="BALANCE_SHEET_EQUATION",
                    passed=delta <= tolerance,
                    lhs_value=lhs,
                    rhs_value=rhs,
                    delta=delta,
                    tolerance=tolerance,
                )
            )

        # Rule 2: Income statement Revenue - |Cost| = GrossProfit
        if {"REVENUE", "COST", "GROSS_PROFIT"}.issubset(by_code):
            lhs = by_code["REVENUE"] - abs(by_code["COST"])
            rhs = by_code["GROSS_PROFIT"]
            delta = abs(lhs - rhs)
            results.append(
                IdentityCheckResult(
                    rule_name="GROSS_PROFIT_EQUATION",
                    passed=delta <= tolerance,
                    lhs_value=lhs,
                    rhs_value=rhs,
                    delta=delta,
                    tolerance=tolerance,
                )
            )

        # Rule 3: Cash flow OperatingCash - |Capex| = FreeCashFlow
        if {"OPERATING_CASH", "CAPEX", "FREE_CASH_FLOW"}.issubset(by_code):
            lhs = by_code["OPERATING_CASH"] - abs(by_code["CAPEX"])
            rhs = by_code["FREE_CASH_FLOW"]
            delta = abs(lhs - rhs)
            results.append(
                IdentityCheckResult(
                    rule_name="FREE_CASH_FLOW_EQUATION",
                    passed=delta <= tolerance,
                    lhs_value=lhs,
                    rhs_value=rhs,
                    delta=delta,
                    tolerance=tolerance,
                )
            )

        # Rule 4: OperatingProfit - |Tax| = NetIncome
        if {"OPERATING_PROFIT", "TAX", "NET_INCOME"}.issubset(by_code):
            lhs = by_code["OPERATING_PROFIT"] - abs(by_code["TAX"])
            rhs = by_code["NET_INCOME"]
            delta = abs(lhs - rhs)
            results.append(
                IdentityCheckResult(
                    rule_name="NET_INCOME_EQUATION",
                    passed=delta <= tolerance,
                    lhs_value=lhs,
                    rhs_value=rhs,
                    delta=delta,
                    tolerance=tolerance,
                )
            )

        return results
