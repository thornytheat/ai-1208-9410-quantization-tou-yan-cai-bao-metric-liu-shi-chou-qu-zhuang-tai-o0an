from __future__ import annotations

from decimal import Decimal, InvalidOperation
import re

from filing_metric_stream.unicode_join.contracts import DecodedSpan

from .contracts import (
    FigureToken,
    LexerConfig,
    LexerErrorCode,
    ParsedFigure,
    TokenKind,
)

_CURRENCY_PREFIXES: tuple[tuple[str, str], ...] = (
    ("HK$", "HKD"),
    ("US$", "USD"),
    ("RMB", "CNY"),
    ("CNY", "CNY"),
    ("USD", "USD"),
    ("HKD", "HKD"),
    ("¥", "CNY"),
    ("￥", "CNY"),
    ("$", "USD"),
    ("€", "EUR"),
)

_CHINESE_SUFFIXES: tuple[tuple[str, str, Decimal], ...] = (
    ("亿元", "yi", Decimal("100000000")),
    ("万元", "wan", Decimal("10000")),
    ("亿", "yi", Decimal("100000000")),
    ("万", "wan", Decimal("10000")),
    ("元", "unit", Decimal("1")),
)

_GROUPED_NUMBER_RE = re.compile(r"^[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?$")


def _unescape_attr_value(raw: str) -> str:
    return (
        raw.replace("&quot;", '"')
        .replace("&apos;", "'")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
    )


def parse_financial_figure(raw_text: str) -> ParsedFigure:
    """Parse financial numeric literal supporting accounting parentheses, symbols, and grouping."""
    original = raw_text.strip()
    if not original:
        raise ValueError("Empty numeric literal")

    working = original.replace("\u00a0", " ").strip()
    currency_hint: str | None = None
    suffix_scale: str | None = None
    suffix_multiplier = Decimal("1")
    is_accounting_negative = False

    for prefix, cur_code in _CURRENCY_PREFIXES:
        if working.startswith(prefix):
            currency_hint = cur_code
            working = working[len(prefix) :].strip()
            break

    if working.startswith("(") and working.endswith(")"):
        is_accounting_negative = True
        working = working[1:-1].strip()
        if currency_hint is None:
            for prefix, cur_code in _CURRENCY_PREFIXES:
                if working.startswith(prefix):
                    currency_hint = cur_code
                    working = working[len(prefix) :].strip()
                    break

    for suffix, scale_name, mult in _CHINESE_SUFFIXES:
        if working.endswith(suffix):
            suffix_scale = scale_name
            suffix_multiplier = mult
            working = working[: -len(suffix)].strip()
            break

    if working.startswith("(") and working.endswith(")") and not is_accounting_negative:
        is_accounting_negative = True
        working = working[1:-1].strip()

    if not _GROUPED_NUMBER_RE.match(working):
        raise ValueError(f"Malformed financial number: {original!r}")

    if is_accounting_negative and working.startswith("-"):
        raise ValueError(f"Ambiguous double-negative financial number: {original!r}")

    normalized_str = working.replace(",", "")
    try:
        value = Decimal(normalized_str)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal value: {original!r}") from exc

    if is_accounting_negative:
        value = -abs(value)

    return ParsedFigure(
        amount=value,
        raw_text=original,
        is_accounting_negative=is_accounting_negative,
        currency_hint=currency_hint,
        suffix_scale=suffix_scale,
        suffix_multiplier=suffix_multiplier,
    )


class IncrementalFigureLexer:
    """Chunk-boundary-invariant incremental lexer for financial filing tags and figures."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self._config = config or LexerConfig()
        self._config.validate()
        self._state = "TEXT"
        self._text_buf: list[str] = []
        self._text_start = 0
        self._tag_buf: list[str] = []
        self._tag_start = 0
        self._quote_char: str = ""
        self._escape_next = False
        self._offset = 0

    def reset(self) -> None:
        self._state = "TEXT"
        self._text_buf.clear()
        self._text_start = 0
        self._tag_buf.clear()
        self._tag_start = 0
        self._quote_char = ""
        self._escape_next = False
        self._offset = 0

    def feed_span(self, span: DecodedSpan, final: bool = False) -> list[FigureToken]:
        return self.feed(span.text, final=final)

    def feed(self, text: str, final: bool = False) -> list[FigureToken]:
        tokens: list[FigureToken] = []
        for ch in text:
            pos = self._offset
            self._offset += 1
            if self._state == "TEXT":
                if ch == "<":
                    self._state = "TAG_START"
                    self._tag_buf = ["<"]
                    self._tag_start = pos
                else:
                    if not self._text_buf:
                        self._text_start = pos
                    self._text_buf.append(ch)
                    if len(self._text_buf) >= self._config.max_text_flush_chars:
                        self._flush_text(tokens, self._offset)
            elif self._state == "TAG_START":
                if ch.isalpha() or ch in ("/", "_"):
                    self._flush_text(tokens, self._tag_start)
                    self._tag_buf.append(ch)
                    self._state = "IN_TAG"
                else:
                    # Treat stray '<' (e.g. "ratio < 5%") as literal text
                    if not self._text_buf:
                        self._text_start = self._tag_start
                    self._text_buf.append("<")
                    self._tag_buf.clear()
                    if ch == "<":
                        self._tag_buf = ["<"]
                        self._tag_start = pos
                        self._state = "TAG_START"
                    else:
                        self._text_buf.append(ch)
                        self._state = "TEXT"
                        if len(self._text_buf) >= self._config.max_text_flush_chars:
                            self._flush_text(tokens, self._offset)
            elif self._state == "IN_TAG":
                self._tag_buf.append(ch)
                if len(self._tag_buf) > self._config.max_token_chars:
                    snippet = "".join(self._tag_buf[:80])
                    tokens.append(
                        FigureToken(
                            kind=TokenKind.LEXER_ERROR,
                            text=snippet,
                            start_offset=self._tag_start,
                            end_offset=self._offset,
                            error_code=LexerErrorCode.TOKEN_BUFFER_OVERFLOW,
                        )
                    )
                    self._tag_buf.clear()
                    self._quote_char = ""
                    self._escape_next = False
                    self._state = "TEXT"
                    continue

                if self._quote_char:
                    if self._escape_next:
                        self._escape_next = False
                    elif ch == "\\":
                        self._escape_next = True
                    elif ch == self._quote_char:
                        self._quote_char = ""
                else:
                    if ch in ('"', "'"):
                        self._quote_char = ch
                    elif ch == ">":
                        raw_tag = "".join(self._tag_buf)
                        self._tag_buf.clear()
                        self._state = "TEXT"
                        tokens.append(self._parse_tag_token(raw_tag, self._tag_start, self._offset))
                    elif ch == "<":
                        # Unclosed previous tag followed by a new tag start
                        broken = "".join(self._tag_buf[:-1])
                        tokens.append(
                            FigureToken(
                                kind=TokenKind.LEXER_ERROR,
                                text=broken,
                                start_offset=self._tag_start,
                                end_offset=pos,
                                error_code=LexerErrorCode.MALFORMED_TAG,
                            )
                        )
                        self._tag_buf = ["<"]
                        self._tag_start = pos
                        self._state = "TAG_START"

        if final:
            if self._state in ("TAG_START", "IN_TAG") and self._tag_buf:
                raw_partial = "".join(self._tag_buf)
                self._tag_buf.clear()
                self._state = "TEXT"
                self._quote_char = ""
                self._escape_next = False
                if raw_partial == "<":
                    if not self._text_buf:
                        self._text_start = self._tag_start
                    self._text_buf.append("<")
                else:
                    tokens.append(
                        FigureToken(
                            kind=TokenKind.LEXER_ERROR,
                            text=raw_partial,
                            start_offset=self._tag_start,
                            end_offset=self._offset,
                            error_code=LexerErrorCode.UNTERMINATED_TAG_EOF,
                        )
                    )
            self._flush_text(tokens, self._offset)

        return tokens

    def _flush_text(self, tokens: list[FigureToken], end_offset: int) -> None:
        if not self._text_buf:
            return
        content = "".join(self._text_buf)
        self._text_buf.clear()
        tokens.append(
            FigureToken(
                kind=TokenKind.TEXT,
                text=content,
                start_offset=self._text_start,
                end_offset=end_offset,
            )
        )

    def _parse_tag_token(self, raw_tag: str, start: int, end: int) -> FigureToken:
        inner = raw_tag[1:-1].strip()
        if not inner:
            return FigureToken(
                kind=TokenKind.LEXER_ERROR,
                text=raw_tag,
                start_offset=start,
                end_offset=end,
                error_code=LexerErrorCode.MALFORMED_TAG,
            )

        is_close = inner.startswith("/")
        if is_close:
            name = inner[1:].strip().lower()
            if not name or not re.match(r"^[a-z_][a-z0-9_-]*$", name):
                return FigureToken(
                    kind=TokenKind.LEXER_ERROR,
                    text=raw_tag,
                    start_offset=start,
                    end_offset=end,
                    error_code=LexerErrorCode.MALFORMED_TAG,
                )
            return FigureToken(
                kind=TokenKind.CLOSE_TAG,
                name=name,
                text=raw_tag,
                start_offset=start,
                end_offset=end,
            )

        self_closing = inner.endswith("/")
        if self_closing:
            inner = inner[:-1].strip()

        idx = 0
        n = len(inner)
        while idx < n and not inner[idx].isspace():
            idx += 1
        tag_name = inner[:idx].lower()
        if not re.match(r"^[a-z_][a-z0-9_-]*$", tag_name):
            return FigureToken(
                kind=TokenKind.LEXER_ERROR,
                text=raw_tag,
                start_offset=start,
                end_offset=end,
                error_code=LexerErrorCode.MALFORMED_TAG,
            )

        attrs: dict[str, str] = {}
        try:
            attrs = self._parse_attributes(inner[idx:])
        except ValueError:
            return FigureToken(
                kind=TokenKind.LEXER_ERROR,
                name=tag_name,
                text=raw_tag,
                start_offset=start,
                end_offset=end,
                error_code=LexerErrorCode.MALFORMED_TAG,
            )

        return FigureToken(
            kind=TokenKind.SELF_CLOSING_TAG if self_closing else TokenKind.OPEN_TAG,
            name=tag_name,
            text=raw_tag,
            attributes=attrs,
            start_offset=start,
            end_offset=end,
        )

    def _parse_attributes(self, attr_src: str) -> dict[str, str]:
        attrs: dict[str, str] = {}
        i = 0
        n = len(attr_src)
        while i < n:
            while i < n and attr_src[i].isspace():
                i += 1
            if i >= n:
                break
            key_start = i
            while i < n and (attr_src[i].isalnum() or attr_src[i] in ("_", "-")):
                i += 1
            key = attr_src[key_start:i].lower()
            if not key:
                raise ValueError("Missing attribute name")
            while i < n and attr_src[i].isspace():
                i += 1
            if i >= n or attr_src[i] != "=":
                raise ValueError(f"Missing '=' after attribute {key}")
            i += 1
            while i < n and attr_src[i].isspace():
                i += 1
            if i >= n:
                raise ValueError(f"Missing value for attribute {key}")

            if attr_src[i] in ('"', "'"):
                quote = attr_src[i]
                i += 1
                val_chars: list[str] = []
                escaped = False
                closed = False
                while i < n:
                    ch = attr_src[i]
                    i += 1
                    if escaped:
                        val_chars.append(ch)
                        escaped = False
                    elif ch == "\\":
                        escaped = True
                    elif ch == quote:
                        closed = True
                        break
                    else:
                        val_chars.append(ch)
                if not closed:
                    raise ValueError(f"Unterminated quoted attribute {key}")
                val = _unescape_attr_value("".join(val_chars))
            else:
                val_start = i
                while i < n and not attr_src[i].isspace():
                    i += 1
                val = _unescape_attr_value(attr_src[val_start:i])

            if len(attrs) >= self._config.max_attributes:
                raise ValueError("Too many attributes on tag")
            attrs[key] = val
        return attrs
