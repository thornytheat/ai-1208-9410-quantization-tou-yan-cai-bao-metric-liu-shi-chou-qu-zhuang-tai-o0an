from __future__ import annotations

from decimal import Decimal
import unittest

from filing_metric_stream.figure_lexer import (
    IncrementalFigureLexer,
    LexerConfig,
    LexerErrorCode,
    TokenKind,
    parse_financial_figure,
)


class TestFigureLexer(unittest.TestCase):
    def test_one_char_cut_equals_whole_buffer_tokens(self) -> None:
        doc = (
            '附注：<table_row period="2025Q4" note="restated \\"Q4\\"">'
            '<metric code="COST" currency="USD" scale="thousand">(1,234.50)</metric>'
            "</table_row>"
        )
        whole = IncrementalFigureLexer().feed(doc, final=True)

        inc = IncrementalFigureLexer()
        one_char = []
        for idx, ch in enumerate(doc):
            one_char.extend(inc.feed(ch, final=(idx == len(doc) - 1)))

        self.assertEqual([t.to_dict() for t in one_char], [t.to_dict() for t in whole])
        open_row = [t for t in one_char if t.kind == TokenKind.OPEN_TAG and t.name == "table_row"][0]
        self.assertEqual(open_row.attributes["note"], 'restated "Q4"')

    def test_parse_financial_figure_accounting_negative_and_currency_hints(self) -> None:
        fig1 = parse_financial_figure("(1,234,567.89)")
        self.assertEqual(fig1.amount, Decimal("-1234567.89"))
        self.assertTrue(fig1.is_accounting_negative)
        self.assertIsNone(fig1.currency_hint)

        fig2 = parse_financial_figure("HK$(8,200.50)")
        self.assertEqual(fig2.amount, Decimal("-8200.50"))
        self.assertEqual(fig2.currency_hint, "HKD")

        fig3 = parse_financial_figure("¥12.50亿")
        self.assertEqual(fig3.amount, Decimal("12.50"))
        self.assertEqual(fig3.currency_hint, "CNY")
        self.assertEqual(fig3.suffix_multiplier, Decimal("100000000"))

    def test_parse_financial_figure_rejects_bad_thousands_grouping(self) -> None:
        for bad in ("1,23", "12,,345", "(-100.00)", "", "abc", "1,2345.00"):
            with self.assertRaises(ValueError):
                parse_financial_figure(bad)

    def test_stray_less_than_in_narrative_preserved_as_text(self) -> None:
        doc = '负债率 < 45%，<metric code="DEBT_RATIO">42.5</metric>'
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        self.assertEqual(tokens[0].kind, TokenKind.TEXT)
        self.assertEqual(tokens[0].text, "负债率 < 45%，")
        self.assertEqual(tokens[1].kind, TokenKind.OPEN_TAG)
        self.assertEqual(tokens[1].name, "metric")

    def test_entity_unescaping_in_attributes(self) -> None:
        doc = '<table_row period="2025Q4" note="A &amp; B &quot;net&quot;"></table_row>'
        tokens = IncrementalFigureLexer().feed(doc, final=True)
        self.assertEqual(tokens[0].attributes["note"], 'A & B "net"')

    def test_token_buffer_overflow_guard(self) -> None:
        lexer = IncrementalFigureLexer(LexerConfig(max_token_chars=64))
        huge = '<metric code="X" note="' + ("A" * 120) + '">100</metric>'
        tokens = lexer.feed(huge, final=True)
        errors = [t for t in tokens if t.kind == TokenKind.LEXER_ERROR]
        self.assertTrue(any(e.error_code == LexerErrorCode.TOKEN_BUFFER_OVERFLOW for e in errors))

    def test_unterminated_tag_at_eof_emits_lexer_error(self) -> None:
        lexer = IncrementalFigureLexer()
        tokens = lexer.feed('<metric code="REV" currency="CNY"', final=True)
        self.assertEqual(len(tokens), 1)
        self.assertEqual(tokens[0].kind, TokenKind.LEXER_ERROR)
        self.assertEqual(tokens[0].error_code, LexerErrorCode.UNTERMINATED_TAG_EOF)


if __name__ == "__main__":
    unittest.main()
