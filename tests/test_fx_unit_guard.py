from __future__ import annotations

from decimal import Decimal
import unittest

from filing_metric_stream.anomalous_rows.contracts import AnomalyErrorCode
from filing_metric_stream.fx_unit_guard import EmitMode, FxUnitGuard
from filing_metric_stream.metric_fsm.contracts import RawMetricItem, RawTableRow
from filing_metric_stream.research_db.contracts import FxRuleVersion


def _rule(ver: str = "fx-v1", usd: str = "7.245000") -> FxRuleVersion:
    return FxRuleVersion(
        version_id=ver,
        revision=1,
        base_currency="CNY",
        rates_to_base={"CNY": Decimal("1.000000"), "USD": Decimal(usd), "HKD": Decimal("0.931000")},
        scale_multipliers={
            "unit": Decimal("1"),
            "thousand": Decimal("1000"),
            "million": Decimal("1000000"),
            "billion": Decimal("1000000000"),
        },
        identity_tolerance=Decimal("0.01"),
    )


def _metric(
    code: str,
    val: str,
    cur: str = "CNY",
    scale: str = "million",
    fx_ver: str = "fx-v1",
    in_row: bool = True,
) -> RawMetricItem:
    return RawMetricItem(
        filing_id="F-G",
        row_seq=1 if in_row else -1,
        period="2025Q4",
        section="balance_sheet",
        code=code,
        currency=cur,
        scale=scale,
        raw_value_text=val,
        fx_version=fx_ver,
        in_table_row=in_row,
        start_offset=0,
        end_offset=10,
    )


class TestFxUnitGuard(unittest.TestCase):
    def test_exact_decimal_conversion_avoids_float_drift(self) -> None:
        guard = FxUnitGuard()
        rule = _rule("fx-v1", usd="7.245000")
        row = RawTableRow(
            filing_id="F-G",
            row_seq=1,
            period="2025Q4",
            section="income_statement",
            default_currency="USD",
            default_scale="thousand",
            fx_version="fx-v1",
            metrics=(
                _metric("REVENUE", "$0.30", cur="USD", scale="thousand"),
                _metric("COST", "(0.10)", cur="USD", scale="thousand"),
                _metric("GROSS_PROFIT", "$0.20", cur="USD", scale="thousand"),
            ),
            start_offset=0,
            end_offset=50,
        )
        decision = guard.evaluate_table_row(row, rule, rule)
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.emit_mode, EmitMode.BUFFERED_ROW)
        by_code = {m.metric_code: m.normalized_amount for m in decision.metrics}
        self.assertEqual(by_code["REVENUE"], Decimal("2173.50"))
        self.assertEqual(by_code["COST"], Decimal("-724.50"))
        self.assertEqual(by_code["GROSS_PROFIT"], Decimal("1449.00"))
        self.assertTrue(all(chk.passed for chk in decision.identity_checks))

    def test_early_emit_standalone_metric_converts_currency_and_scale(self) -> None:
        guard = FxUnitGuard()
        rule = _rule()
        item = _metric("CASH", "HK$200.00", cur="HKD", scale="million", in_row=False)
        dec = guard.evaluate_standalone(item, rule, rule)
        self.assertTrue(dec.accepted)
        self.assertEqual(dec.emit_mode, EmitMode.EARLY_STANDALONE)
        self.assertEqual(dec.metrics[0].normalized_amount, Decimal("186200000.00"))

    def test_broken_balance_sheet_identity_quarantines_entire_row(self) -> None:
        guard = FxUnitGuard()
        rule = _rule()
        row = RawTableRow(
            filing_id="F-G",
            row_seq=2,
            period="2025Q4",
            section="balance_sheet",
            default_currency="CNY",
            default_scale="million",
            fx_version="fx-v1",
            metrics=(
                _metric("ASSETS", "1,000.00"),
                _metric("LIABILITIES", "600.00"),
                _metric("EQUITY", "350.00"),
            ),
            start_offset=0,
            end_offset=50,
        )
        dec = guard.evaluate_table_row(row, rule, rule)
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.emit_mode, EmitMode.QUARANTINED)
        self.assertEqual(dec.rejection_code, AnomalyErrorCode.IDENTITY_MISMATCH)
        self.assertEqual(dec.metrics, ())

    def test_currency_symbol_mismatch_rejected(self) -> None:
        guard = FxUnitGuard()
        rule = _rule()
        item = _metric("REVENUE", "$500.00", cur="CNY", scale="million", in_row=False)
        dec = guard.evaluate_standalone(item, rule, rule)
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.rejection_code, AnomalyErrorCode.CURRENCY_MISMATCH)

    def test_double_scale_chinese_suffix_with_million_rejected(self) -> None:
        guard = FxUnitGuard()
        rule = _rule()
        item = _metric("ASSETS", "¥120万", cur="CNY", scale="million", in_row=False)
        dec = guard.evaluate_standalone(item, rule, rule)
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.rejection_code, AnomalyErrorCode.UNSUPPORTED_SCALE)

    def test_stale_fx_version_rejected_for_row_and_standalone(self) -> None:
        guard = FxUnitGuard()
        old_rule = _rule("fx-v1")
        new_rule = _rule("fx-v2", usd="7.300000")
        item = _metric("CASH", "$100.00", cur="USD", scale="thousand", fx_ver="fx-v1", in_row=False)
        dec = guard.evaluate_standalone(item, old_rule, new_rule)
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.rejection_code, AnomalyErrorCode.STALE_FX_VERSION)

        row = RawTableRow(
            filing_id="F-G",
            row_seq=3,
            period="2025Q4",
            section="cash_flow",
            default_currency="CNY",
            default_scale="unit",
            fx_version="fx-v1",
            metrics=(_metric("OPERATING_CASH", "100", scale="unit"),),
            start_offset=0,
            end_offset=10,
        )
        dec2 = guard.evaluate_table_row(row, old_rule, new_rule)
        self.assertFalse(dec2.accepted)
        self.assertEqual(dec2.rejection_code, AnomalyErrorCode.STALE_FX_VERSION)

    def test_unsupported_currency_and_invalid_number_rejected(self) -> None:
        guard = FxUnitGuard()
        rule = _rule()
        bad_cur = _metric("CASH", "100", cur="JPY", scale="unit", in_row=False)
        self.assertEqual(
            guard.evaluate_standalone(bad_cur, rule, rule).rejection_code,
            AnomalyErrorCode.UNSUPPORTED_CURRENCY,
        )
        bad_num = _metric("CASH", "N/A", cur="CNY", scale="unit", in_row=False)
        self.assertEqual(
            guard.evaluate_standalone(bad_num, rule, rule).rejection_code,
            AnomalyErrorCode.INVALID_NUMERIC_VALUE,
        )


if __name__ == "__main__":
    unittest.main()
