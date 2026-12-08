from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum


class TokenKind(str, Enum):
    TEXT = "TEXT"
    OPEN_TAG = "OPEN_TAG"
    CLOSE_TAG = "CLOSE_TAG"
    SELF_CLOSING_TAG = "SELF_CLOSING_TAG"
    LEXER_ERROR = "LEXER_ERROR"


class LexerErrorCode(str, Enum):
    TOKEN_BUFFER_OVERFLOW = "TOKEN_BUFFER_OVERFLOW"
    MALFORMED_TAG = "MALFORMED_TAG"
    UNTERMINATED_TAG_EOF = "UNTERMINATED_TAG_EOF"
    INVALID_NUMBER_FORMAT = "INVALID_NUMBER_FORMAT"


@dataclass(frozen=True)
class LexerConfig:
    max_token_chars: int = 8192
    max_text_flush_chars: int = 4096
    max_attributes: int = 16

    def validate(self) -> None:
        if self.max_token_chars < 64:
            raise ValueError("max_token_chars must be >= 64")
        if self.max_text_flush_chars < 64:
            raise ValueError("max_text_flush_chars must be >= 64")
        if self.max_attributes < 1:
            raise ValueError("max_attributes must be >= 1")


@dataclass(frozen=True)
class FigureToken:
    kind: TokenKind
    name: str = ""
    text: str = ""
    attributes: dict[str, str] = field(default_factory=dict)
    start_offset: int = 0
    end_offset: int = 0
    error_code: LexerErrorCode | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind.value,
            "name": self.name,
            "text": self.text,
            "attributes": dict(self.attributes),
            "start_offset": self.start_offset,
            "end_offset": self.end_offset,
            "error_code": self.error_code.value if self.error_code else None,
        }


@dataclass(frozen=True)
class ParsedFigure:
    amount: Decimal
    raw_text: str
    is_accounting_negative: bool
    currency_hint: str | None = None
    suffix_scale: str | None = None
    suffix_multiplier: Decimal = Decimal("1")

    def to_dict(self) -> dict[str, object]:
        return {
            "amount": str(self.amount),
            "raw_text": self.raw_text,
            "is_accounting_negative": self.is_accounting_negative,
            "currency_hint": self.currency_hint,
            "suffix_scale": self.suffix_scale,
            "suffix_multiplier": str(self.suffix_multiplier),
        }
