from __future__ import annotations

from .contracts import (
    DecodedSpan,
    DecoderConfig,
    DecoderErrorCode,
    DecoderIssue,
    DecoderSnapshot,
    UnicodeJoinError,
)

_UTF8_BOM = b"\xef\xbb\xbf"


def _expected_utf8_len(lead: int) -> int:
    if lead <= 0x7F:
        return 1
    if 0xC2 <= lead <= 0xDF:
        return 2
    if 0xE0 <= lead <= 0xEF:
        return 3
    if 0xF0 <= lead <= 0xF4:
        return 4
    return 0


def _is_continuation_byte(byte_val: int) -> bool:
    return (byte_val & 0xC0) == 0x80


def _is_valid_multibyte_prefix(buf: bytes) -> bool:
    """Validate RFC 3629 UTF-8 byte constraints for a partial or full sequence."""
    if not buf:
        return True
    b0 = buf[0]
    expected = _expected_utf8_len(b0)
    if expected == 0:
        return False
    if len(buf) == 1:
        return True
    b1 = buf[1]
    if not _is_continuation_byte(b1):
        return False
    if b0 == 0xE0 and b1 < 0xA0:
        return False
    if b0 == 0xED and b1 > 0x9F:
        return False
    if b0 == 0xF0 and b1 < 0x90:
        return False
    if b0 == 0xF4 and b1 > 0x8F:
        return False
    for idx in range(2, len(buf)):
        if not _is_continuation_byte(buf[idx]):
            return False
    return True


class IncrementalUtf8Joiner:
    """Byte-exact incremental UTF-8 and BOM decoder tracking byte and codepoint offsets."""

    def __init__(self, config: DecoderConfig | None = None) -> None:
        self._config = config or DecoderConfig()
        self._pending = bytearray()
        self._bom_checked = False
        self._bom_detected = False
        self._bom_stripped = False
        self._total_bytes_received = 0
        self._committed_byte_offset = 0
        self._committed_codepoint_offset = 0
        self._finalized = False
        self._issue_count = 0

    def reset(self) -> None:
        self._pending.clear()
        self._bom_checked = False
        self._bom_detected = False
        self._bom_stripped = False
        self._total_bytes_received = 0
        self._committed_byte_offset = 0
        self._committed_codepoint_offset = 0
        self._finalized = False
        self._issue_count = 0

    def feed(self, chunk: bytes, final: bool = False) -> DecodedSpan:
        if not isinstance(chunk, (bytes, bytearray)):
            raise TypeError("chunk must be bytes")
        if self._finalized:
            raise UnicodeJoinError(
                DecoderErrorCode.DECODER_ALREADY_FINALIZED,
                "Decoder has already been finalized",
                self._committed_byte_offset,
            )

        if chunk:
            self._total_bytes_received += len(chunk)
            self._pending.extend(chunk)

        issues: list[DecoderIssue] = []
        bom_stripped_this_call = False

        if not self._bom_checked:
            if len(self._pending) < 3 and not final:
                if self._pending and not _UTF8_BOM.startswith(bytes(self._pending)):
                    self._bom_checked = True
                else:
                    return DecodedSpan(
                        text="",
                        start_byte=self._committed_byte_offset,
                        end_byte=self._committed_byte_offset,
                        start_codepoint=self._committed_codepoint_offset,
                        end_codepoint=self._committed_codepoint_offset,
                        bom_stripped=False,
                        issues=(),
                    )
            else:
                self._bom_checked = True
                if bytes(self._pending[:3]) == _UTF8_BOM:
                    self._bom_detected = True
                    if self._config.strip_bom:
                        del self._pending[:3]
                        self._committed_byte_offset += 3
                        self._bom_stripped = True
                        bom_stripped_this_call = True

        start_byte = self._committed_byte_offset
        start_cp = self._committed_codepoint_offset
        out_chars: list[str] = []

        buf = bytes(self._pending)
        pos = 0
        n = len(buf)

        while pos < n:
            b0 = buf[pos]
            if b0 <= 0x7F:
                out_chars.append(chr(b0))
                pos += 1
                self._committed_byte_offset += 1
                self._committed_codepoint_offset += 1
                continue

            expected = _expected_utf8_len(b0)
            if expected == 0:
                issue = DecoderIssue(
                    code=DecoderErrorCode.INVALID_UTF8_SEQUENCE,
                    message=f"Invalid UTF-8 lead byte 0x{b0:02x}",
                    byte_offset=self._committed_byte_offset,
                    raw_hex=f"{b0:02x}",
                )
                self._handle_issue(issue, issues, out_chars)
                pos += 1
                self._committed_byte_offset += 1
                continue

            remaining = n - pos
            if remaining < expected:
                partial = buf[pos:n]
                if not _is_valid_multibyte_prefix(partial):
                    issue = DecoderIssue(
                        code=DecoderErrorCode.INVALID_UTF8_SEQUENCE,
                        message=f"Malformed UTF-8 prefix {partial.hex()}",
                        byte_offset=self._committed_byte_offset,
                        raw_hex=buf[pos : pos + 1].hex(),
                    )
                    self._handle_issue(issue, issues, out_chars)
                    pos += 1
                    self._committed_byte_offset += 1
                    continue
                if final:
                    issue = DecoderIssue(
                        code=DecoderErrorCode.TRUNCATED_MULTIBYTE_EOF,
                        message=f"Truncated {expected}-byte UTF-8 sequence at EOF ({remaining} bytes present)",
                        byte_offset=self._committed_byte_offset,
                        raw_hex=partial.hex(),
                    )
                    self._handle_issue(issue, issues, out_chars)
                    pos = n
                    self._committed_byte_offset += remaining
                break

            candidate = buf[pos : pos + expected]
            if _is_valid_multibyte_prefix(candidate):
                decoded = candidate.decode("utf-8")
                out_chars.append(decoded)
                pos += expected
                self._committed_byte_offset += expected
                self._committed_codepoint_offset += len(decoded)
            else:
                issue = DecoderIssue(
                    code=DecoderErrorCode.INVALID_UTF8_SEQUENCE,
                    message=f"Invalid UTF-8 byte sequence {candidate.hex()}",
                    byte_offset=self._committed_byte_offset,
                    raw_hex=f"{b0:02x}",
                )
                self._handle_issue(issue, issues, out_chars)
                pos += 1
                self._committed_byte_offset += 1

        del self._pending[:pos]
        if final:
            self._finalized = True

        text = "".join(out_chars)
        return DecodedSpan(
            text=text,
            start_byte=start_byte,
            end_byte=self._committed_byte_offset,
            start_codepoint=start_cp,
            end_codepoint=self._committed_codepoint_offset,
            bom_stripped=bom_stripped_this_call,
            issues=tuple(issues),
        )

    def finalize(self) -> DecodedSpan:
        return self.feed(b"", final=True)

    def snapshot(self) -> DecoderSnapshot:
        return DecoderSnapshot(
            total_bytes_received=self._total_bytes_received,
            total_bytes_committed=self._committed_byte_offset,
            pending_bytes=len(self._pending),
            total_codepoints=self._committed_codepoint_offset,
            bom_detected=self._bom_detected,
            bom_stripped=self._bom_stripped,
            finalized=self._finalized,
            issue_count=self._issue_count,
        )

    def _handle_issue(
        self,
        issue: DecoderIssue,
        issues: list[DecoderIssue],
        out_chars: list[str],
    ) -> None:
        self._issue_count += 1
        if self._config.strict_mode:
            raise UnicodeJoinError(issue.code, issue.message, issue.byte_offset)
        issues.append(issue)
        if self._config.replacement_char:
            out_chars.append(self._config.replacement_char)
            self._committed_codepoint_offset += len(self._config.replacement_char)
