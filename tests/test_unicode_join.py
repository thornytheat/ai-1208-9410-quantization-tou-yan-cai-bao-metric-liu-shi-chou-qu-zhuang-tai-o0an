from __future__ import annotations

import unittest

from filing_metric_stream.unicode_join import (
    DecoderConfig,
    DecoderErrorCode,
    IncrementalUtf8Joiner,
    UnicodeJoinError,
)


class TestUnicodeJoin(unittest.TestCase):
    def test_split_multibyte_financial_symbols_one_byte_at_a_time(self) -> None:
        text = "资产¥1,234.50万 欧元€980亿"
        raw = text.encode("utf-8")
        joiner = IncrementalUtf8Joiner()
        parts: list[str] = []
        for idx, b in enumerate(raw):
            span = joiner.feed(bytes([b]), final=(idx == len(raw) - 1))
            parts.append(span.text)
            self.assertEqual(span.issues, ())

        self.assertEqual("".join(parts), text)
        snap = joiner.snapshot()
        self.assertEqual(snap.total_bytes_committed, len(raw))
        self.assertEqual(snap.total_codepoints, len(text))
        self.assertEqual(snap.pending_bytes, 0)

    def test_bom_split_across_three_one_byte_chunks(self) -> None:
        raw = b"\xef\xbb\xbf" + "¥500万".encode("utf-8")
        joiner = IncrementalUtf8Joiner(DecoderConfig(strip_bom=True))
        s0 = joiner.feed(raw[0:1])
        s1 = joiner.feed(raw[1:2])
        s2 = joiner.feed(raw[2:3])
        self.assertEqual(s0.text, "")
        self.assertEqual(s1.text, "")
        self.assertTrue(s2.bom_stripped)
        self.assertEqual(s2.end_byte, 3)
        self.assertEqual(s2.end_codepoint, 0)

        rest = joiner.feed(raw[3:], final=True)
        self.assertEqual(rest.text, "¥500万")
        self.assertEqual(rest.start_byte, 3)
        self.assertEqual(rest.end_byte, len(raw))
        self.assertEqual(rest.start_codepoint, 0)
        self.assertEqual(rest.end_codepoint, 5)
        self.assertTrue(joiner.snapshot().bom_detected)

    def test_non_bom_short_prefix_emits_immediately(self) -> None:
        joiner = IncrementalUtf8Joiner()
        span = joiner.feed(b"<")
        self.assertEqual(span.text, "<")
        self.assertEqual(span.start_byte, 0)
        self.assertEqual(span.end_byte, 1)
        self.assertEqual(span.end_codepoint, 1)
        self.assertFalse(joiner.snapshot().bom_detected)

    def test_invalid_utf8_replace_mode_preserves_offsets_and_recovers(self) -> None:
        raw = b"A\xff\xfe" + "亿".encode("utf-8") + b"B"
        joiner = IncrementalUtf8Joiner(DecoderConfig(strict_mode=False))
        span = joiner.feed(raw, final=True)
        self.assertEqual(span.text, "A\ufffd\ufffd亿B")
        self.assertEqual(len(span.issues), 2)
        self.assertEqual(span.issues[0].code, DecoderErrorCode.INVALID_UTF8_SEQUENCE)
        self.assertEqual(span.issues[0].byte_offset, 1)
        self.assertEqual(span.issues[1].byte_offset, 2)
        self.assertEqual(span.end_byte, len(raw))
        self.assertEqual(span.end_codepoint, 5)

    def test_invalid_utf8_strict_mode_raises(self) -> None:
        joiner = IncrementalUtf8Joiner(DecoderConfig(strict_mode=True))
        with self.assertRaises(UnicodeJoinError) as ctx:
            joiner.feed(b"ok\xc0\xaf")
        self.assertEqual(ctx.exception.code, DecoderErrorCode.INVALID_UTF8_SEQUENCE)
        self.assertEqual(ctx.exception.byte_offset, 2)

    def test_truncated_multibyte_at_eof_emits_issue(self) -> None:
        partial_yi = "亿".encode("utf-8")[:2]
        joiner = IncrementalUtf8Joiner(DecoderConfig(strict_mode=False))
        s1 = joiner.feed(b"10" + partial_yi, final=False)
        self.assertEqual(s1.text, "10")
        self.assertEqual(joiner.snapshot().pending_bytes, 2)

        s2 = joiner.finalize()
        self.assertEqual(len(s2.issues), 1)
        self.assertEqual(s2.issues[0].code, DecoderErrorCode.TRUNCATED_MULTIBYTE_EOF)
        self.assertEqual(s2.issues[0].byte_offset, 2)

    def test_feed_after_finalize_rejected_and_reset_works(self) -> None:
        joiner = IncrementalUtf8Joiner()
        joiner.feed(b"abc", final=True)
        with self.assertRaises(UnicodeJoinError) as ctx:
            joiner.feed(b"d")
        self.assertEqual(ctx.exception.code, DecoderErrorCode.DECODER_ALREADY_FINALIZED)

        joiner.reset()
        span = joiner.feed("万".encode("utf-8"), final=True)
        self.assertEqual(span.text, "万")
        self.assertEqual(span.start_byte, 0)
        self.assertEqual(span.end_byte, 3)


if __name__ == "__main__":
    unittest.main()
