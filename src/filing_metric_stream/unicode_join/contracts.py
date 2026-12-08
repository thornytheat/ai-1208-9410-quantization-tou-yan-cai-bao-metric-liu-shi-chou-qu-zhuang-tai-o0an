from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class DecoderErrorCode(str, Enum):
    INVALID_UTF8_SEQUENCE = "INVALID_UTF8_SEQUENCE"
    TRUNCATED_MULTIBYTE_EOF = "TRUNCATED_MULTIBYTE_EOF"
    DECODER_ALREADY_FINALIZED = "DECODER_ALREADY_FINALIZED"


class UnicodeJoinError(Exception):
    def __init__(self, code: DecoderErrorCode, message: str, byte_offset: int) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.byte_offset = byte_offset

    def to_dict(self) -> dict[str, object]:
        return {
            "code": self.code.value,
            "message": self.message,
            "byte_offset": self.byte_offset,
        }


@dataclass(frozen=True)
class DecoderConfig:
    strip_bom: bool = True
    strict_mode: bool = False
    replacement_char: str = "\ufffd"


@dataclass(frozen=True)
class DecoderIssue:
    code: DecoderErrorCode
    message: str
    byte_offset: int
    raw_hex: str

    def to_dict(self) -> dict[str, object]:
        return {
            "code": self.code.value,
            "message": self.message,
            "byte_offset": self.byte_offset,
            "raw_hex": self.raw_hex,
        }


@dataclass(frozen=True)
class DecodedSpan:
    text: str
    start_byte: int
    end_byte: int
    start_codepoint: int
    end_codepoint: int
    bom_stripped: bool = False
    issues: tuple[DecoderIssue, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        return {
            "text": self.text,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_codepoint": self.start_codepoint,
            "end_codepoint": self.end_codepoint,
            "bom_stripped": self.bom_stripped,
            "issues": [issue.to_dict() for issue in self.issues],
        }


@dataclass(frozen=True)
class DecoderSnapshot:
    total_bytes_received: int
    total_bytes_committed: int
    pending_bytes: int
    total_codepoints: int
    bom_detected: bool
    bom_stripped: bool
    finalized: bool
    issue_count: int
