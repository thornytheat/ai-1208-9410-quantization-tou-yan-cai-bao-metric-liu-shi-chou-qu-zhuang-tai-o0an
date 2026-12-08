from __future__ import annotations

from decimal import Decimal
import unittest

from filing_metric_stream.figure_lexer import IncrementalFigureLexer
from filing_metric_stream.metric_fsm import (
    FinancialMetricFSM,
    FsmConfig,
    FsmEventKind,
    FsmState,
)
from filing_metric_stream.research_db.contracts import FxRuleVersion


def _make_fx_rule(version_id: str = "fx-v1") -> FxRuleVersion:
    return FxRuleVersion(
        version_id=version_id,
        revision=1,
        base_currency="CNY",
        rates_to_base={"CNY": Decimal("1"), "USD": Decimal("7.245"), "HKD": Decimal("0.931")},
        scale_multipliers={"unit": Decimal("1"), "thousand": Decimal("1000"), "million": Decimal("1000000")},
    )


class TestMetricFSM(unittest.TestCase):
    def test_table_row_and_standalone_metric_extraction(self) -> None:
        doc = (
            '现金：<metric code="CASH" currency="USD" scale="thousand">$500</metric>\n'
            '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
            '<metric code="ASSETS">100</metric>'
            '<metric code="LIABILITIES">40</metric>'
            '<metric code="EQUITY">60</metric>'
            "</table_row>"
        )
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-1", _make_fx_rule("fx-2025Q4"))
        events = fsm.feed_tokens(tokens, final=True)

        standalone = [e.standalone_metric for e in events if e.kind == FsmEventKind.STANDALONE_METRIC]
        rows = [e.table_row for e in events if e.kind == FsmEventKind.TABLE_ROW_COMPLETE]
        self.assertEqual(len(standalone), 1)
        self.assertEqual(standalone[0].code, "CASH")
        self.assertEqual(standalone[0].fx_version, "fx-2025Q4")
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(rows[0].metrics), 3)
        self.assertEqual(rows[0].metrics[0].currency, "CNY")
        self.assertEqual(rows[0].metrics[0].scale, "million")
        self.assertEqual(fsm.snapshot().state, FsmState.FINALIZED)

    def test_unclosed_metric_inside_row_triggers_error_and_resyncs_next_row(self) -> None:
        doc = (
            '<table_row period="2025Q4" section="balance_sheet">'
            '<metric code="ASSETS">100'
            "</table_row>"
            '<table_row period="2025Q4" section="balance_sheet">'
            '<metric code="ASSETS" currency="CNY" scale="unit">10</metric>'
            "</table_row>"
        )
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-2", _make_fx_rule())
        events = fsm.feed_tokens(tokens, final=True)

        errors = [e.error for e in events if e.kind == FsmEventKind.FSM_ERROR]
        rows = [e.table_row for e in events if e.kind == FsmEventKind.TABLE_ROW_COMPLETE]
        self.assertTrue(any(err.error_code == "UNCLOSED_TAG" for err in errors))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].row_seq, 2)
        self.assertEqual(rows[0].metrics[0].raw_value_text, "10")

    def test_nesting_depth_limit_blocks_deep_tags(self) -> None:
        doc = (
            "<filing><statement><section><footnote><div>"
            '<table_row period="2025Q4"><metric code="REV">10</metric></table_row>'
            "</div></footnote></section></statement></filing>"
        )
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-3", _make_fx_rule(), FsmConfig(max_nesting_depth=4))
        events = fsm.feed_tokens(tokens, final=True)
        errors = [e.error for e in events if e.kind == FsmEventKind.FSM_ERROR]
        self.assertTrue(any(err.error_code == "NESTING_LIMIT_EXCEEDED" for err in errors))

    def test_truncated_eof_emits_error_for_open_row_and_metric(self) -> None:
        doc = '<table_row period="2025Q4"><metric code="REV">123'
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-4", _make_fx_rule())
        events = fsm.feed_tokens(tokens, final=True)
        error_codes = [e.error.error_code for e in events if e.kind == FsmEventKind.FSM_ERROR]
        self.assertEqual(error_codes.count("TRUNCATED_EOF"), 2)

    def test_mismatched_close_tag_reported(self) -> None:
        doc = "</table_row></metric>"
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-5", _make_fx_rule())
        events = fsm.feed_tokens(tokens, final=True)
        error_codes = [e.error.error_code for e in events if e.kind == FsmEventKind.FSM_ERROR]
        self.assertEqual(error_codes, ["MISMATCHED_CLOSE_TAG", "MISMATCHED_CLOSE_TAG"])

    def test_nested_table_row_isolates_first_and_parses_second(self) -> None:
        doc = (
            '<table_row period="2025Q3"><metric code="A">1</metric>'
            '<table_row period="2025Q4"><metric code="B">2</metric></table_row>'
        )
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-6", _make_fx_rule())
        events = fsm.feed_tokens(tokens, final=True)
        errors = [e.error.error_code for e in events if e.kind == FsmEventKind.FSM_ERROR]
        rows = [e.table_row for e in events if e.kind == FsmEventKind.TABLE_ROW_COMPLETE]
        self.assertIn("UNCLOSED_TAG", errors)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].period, "2025Q4")
        self.assertEqual(rows[0].metrics[0].code, "B")

    def test_container_section_and_period_inheritance(self) -> None:
        doc = (
            '<section type="income_statement" period="2025Q2">'
            '<metric code="REVENUE" currency="USD" scale="thousand">100</metric>'
            "</section>"
        )
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        fsm = FinancialMetricFSM("F-7", _make_fx_rule())
        events = fsm.feed_tokens(tokens, final=True)
        metric = events[0].standalone_metric
        self.assertEqual(metric.section, "income_statement")
        self.assertEqual(metric.period, "2025Q2")


if __name__ == "__main__":
    unittest.main()
