"""Declarative accounting identity rules shared by the stream guard and the
versioned reconciliation sheet.

The evaluator is deliberately pure: it takes normalized base-currency amounts
keyed by metric code plus optional per-term rounding half-widths (the value of
half the last displayed digit after scale/FX conversion). Normal rounding gaps
inside that envelope never block a compliant report; large plugging gaps still
fail the identity. Negative tax / cost / capex are deduction-style figures and
are compared by absolute value per the protocol specification.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Callable, Mapping

from .contracts import IdentityCheckResult

_ZERO = Decimal("0")
_DEFAULT_TOL = Decimal("0.01")


@dataclass(frozen=True)
class IdentityRuleSpec:
    rule_name: str
    label_zh: str
    required_codes: tuple[str, ...]
    applicable_sections: frozenset[str]
    evaluator: Callable[[Mapping[str, Decimal]], tuple[Decimal, Decimal, tuple[str, ...]]]

    def applies_to(self, section: str, codes: set[str]) -> bool:
        return section in self.applicable_sections and set(self.required_codes).issubset(codes)


def _balance_sheet(amounts: Mapping[str, Decimal]) -> tuple[Decimal, Decimal, tuple[str, ...]]:
    lhs = amounts["ASSETS"]
    rhs = amounts["LIABILITIES"] + amounts["EQUITY"]
    return lhs, rhs, ("ASSETS", "LIABILITIES", "EQUITY")


def _gross_profit(amounts: Mapping[str, Decimal]) -> tuple[Decimal, Decimal, tuple[str, ...]]:
    lhs = amounts["REVENUE"] - abs(amounts["COST"])
    rhs = amounts["GROSS_PROFIT"]
    return lhs, rhs, ("REVENUE", "COST", "GROSS_PROFIT")


def _free_cash_flow(amounts: Mapping[str, Decimal]) -> tuple[Decimal, Decimal, tuple[str, ...]]:
    lhs = amounts["OPERATING_CASH"] - abs(amounts["CAPEX"])
    rhs = amounts["FREE_CASH_FLOW"]
    return lhs, rhs, ("OPERATING_CASH", "CAPEX", "FREE_CASH_FLOW")


def _net_income(amounts: Mapping[str, Decimal]) -> tuple[Decimal, Decimal, tuple[str, ...]]:
    # TAX is a deduction-style line: accounting parentheses / negative sign denotes
    # tax expense (or a negative tax credit). abs() keeps both conventions compliant.
    lhs = amounts["OPERATING_PROFIT"] - abs(amounts["TAX"])
    rhs = amounts["NET_INCOME"]
    return lhs, rhs, ("OPERATING_PROFIT", "TAX", "NET_INCOME")


IDENTITY_RULES: tuple[IdentityRuleSpec, ...] = (
    IdentityRuleSpec(
        rule_name="BALANCE_SHEET_EQUATION",
        label_zh="资产负债表勾稽：资产 = 负债 + 所有者权益",
        required_codes=("ASSETS", "LIABILITIES", "EQUITY"),
        applicable_sections=frozenset({"balance_sheet"}),
        evaluator=_balance_sheet,
    ),
    IdentityRuleSpec(
        rule_name="GROSS_PROFIT_EQUATION",
        label_zh="利润表勾稽：收入 - 成本 = 毛利",
        required_codes=("REVENUE", "COST", "GROSS_PROFIT"),
        applicable_sections=frozenset({"income_statement"}),
        evaluator=_gross_profit,
    ),
    IdentityRuleSpec(
        rule_name="FREE_CASH_FLOW_EQUATION",
        label_zh="现金流量表勾稽：经营现金流 - 资本开支 = 自由现金流",
        required_codes=("OPERATING_CASH", "CAPEX", "FREE_CASH_FLOW"),
        applicable_sections=frozenset({"cash_flow"}),
        evaluator=_free_cash_flow,
    ),
    IdentityRuleSpec(
        rule_name="NET_INCOME_EQUATION",
        label_zh="利润表勾稽：营业利润 - 税额 = 净利润（负税额按扣减项处理）",
        required_codes=("OPERATING_PROFIT", "TAX", "NET_INCOME"),
        applicable_sections=frozenset({"income_statement"}),
        evaluator=_net_income,
    ),
)

RULE_BY_NAME: dict[str, IdentityRuleSpec] = {spec.rule_name: spec for spec in IDENTITY_RULES}


def rounding_half_width(raw_amount: Decimal, scale_factor: Decimal, fx_rate: Decimal) -> Decimal:
    """Base-currency half width of one last displayed digit of ``raw_amount``.

    A literal with exponent ``e`` (e.g. ``Decimal('12.34')`` has e=-2) is rounded
    to its last digit, so the maximum rounding perturbation of that term is
    ``0.5 * 10**e`` raw units, converted through the effective scale factor
    (declared scale × Chinese suffix) and the FX rate.
    """
    try:
        exponent = raw_amount.as_tuple().exponent
        if isinstance(exponent, int) and exponent < 0:
            last_digit_place = Decimal(10) ** exponent
        else:
            last_digit_place = Decimal("1")
    except Exception:  # pragma: no cover - defensive for unusual Decimal shapes
        last_digit_place = Decimal("0.01")
    return (last_digit_place / Decimal("2")) * scale_factor * fx_rate


def evaluate_identity_rules(
    *,
    section: str,
    amounts: Mapping[str, Decimal],
    half_widths: Mapping[str, Decimal] | None = None,
    base_tolerance: Decimal = _DEFAULT_TOL,
    rounding_tolerance_enabled: bool = True,
) -> list[IdentityCheckResult]:
    """Evaluate every identity rule whose required codes are all present.

    Rule firing follows the historical code-subset semantics (a row carrying the
    three balance-sheet codes is checked by the balance equation regardless of the
    row's declared section label). Section/period isolation is enforced later when
    disclosure evidence is linked to a conclusion.
    """
    half_widths = half_widths or {}
    results: list[IdentityCheckResult] = []
    codes = set(amounts)
    for spec in IDENTITY_RULES:
        if not set(spec.required_codes).issubset(codes):
            continue
        lhs, rhs, involved = spec.evaluator(amounts)
        delta = abs(lhs - rhs)
        allowance = Decimal(base_tolerance or _DEFAULT_TOL)
        if rounding_tolerance_enabled:
            for code in involved:
                width = half_widths.get(code)
                if width is not None:
                    allowance += abs(width)
        results.append(
            IdentityCheckResult(
                rule_name=spec.rule_name,
                passed=delta <= allowance,
                lhs_value=lhs,
                rhs_value=rhs,
                delta=delta,
                tolerance=allowance,
            )
        )
    return results
