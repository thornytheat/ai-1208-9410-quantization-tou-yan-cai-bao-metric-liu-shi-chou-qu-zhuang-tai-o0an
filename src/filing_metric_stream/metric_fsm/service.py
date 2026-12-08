from __future__ import annotations

from dataclasses import dataclass, field

from filing_metric_stream.figure_lexer.contracts import FigureToken, TokenKind
from filing_metric_stream.research_db.contracts import FxRuleVersion

from .contracts import (
    FsmConfig,
    FsmErrorEvent,
    FsmEvent,
    FsmEventKind,
    FsmSnapshot,
    FsmState,
    RawMetricItem,
    RawTableRow,
)

_CONTAINER_TAGS = frozenset({"filing", "statement", "section", "footnote", "note", "table", "div"})


@dataclass
class _ActiveRow:
    row_seq: int
    period: str
    section: str
    default_currency: str
    default_scale: str
    start_offset: int
    metrics: list[RawMetricItem] = field(default_factory=list)
    poisoned: bool = False


@dataclass
class _ActiveMetric:
    code: str
    currency: str
    scale: str
    period: str
    section: str
    in_table_row: bool
    start_offset: int
    attributes: dict[str, str]
    text_parts: list[str] = field(default_factory=list)
    text_len: int = 0


class FinancialMetricFSM:
    """State machine tracking financial statement sections, fiscal periods, table rows, and metrics."""

    def __init__(
        self,
        filing_id: str,
        fx_rule: FxRuleVersion,
        config: FsmConfig | None = None,
    ) -> None:
        self._filing_id = filing_id
        self._fx_version = fx_rule.version_id
        self._default_base_currency = fx_rule.base_currency
        self._config = config or FsmConfig()
        self._config.validate()

        self._state = FsmState.NARRATIVE
        self._tag_stack: list[str] = []
        self._section_stack: list[str] = ["footnote"]
        self._period_stack: list[str] = ["UNSPECIFIED"]
        self._active_row: _ActiveRow | None = None
        self._active_metric: _ActiveMetric | None = None
        self._row_seq = 0
        self._standalone_seq = 0
        self._rows_emitted = 0
        self._standalone_emitted = 0
        self._error_count = 0
        self._last_offset = 0

    @property
    def fx_version(self) -> str:
        return self._fx_version

    def feed_tokens(self, tokens: list[FigureToken], final: bool = False) -> list[FsmEvent]:
        events: list[FsmEvent] = []
        for token in tokens:
            self._last_offset = max(self._last_offset, token.end_offset)
            if token.kind == TokenKind.LEXER_ERROR:
                self._handle_lexer_error(token, events)
            elif token.kind == TokenKind.TEXT:
                self._handle_text(token)
            elif token.kind == TokenKind.OPEN_TAG:
                self._handle_open_tag(token, events)
            elif token.kind == TokenKind.CLOSE_TAG:
                self._handle_close_tag(token, events)
            elif token.kind == TokenKind.SELF_CLOSING_TAG:
                self._handle_self_closing_tag(token, events)

        if final:
            events.extend(self.finalize())
        return events

    def finalize(self) -> list[FsmEvent]:
        events: list[FsmEvent] = []
        if self._state == FsmState.FINALIZED:
            return events

        if self._active_metric is not None:
            events.append(
                self._emit_error(
                    error_code="TRUNCATED_EOF",
                    detail=f"Unclosed <metric code={self._active_metric.code!r}> at EOF",
                    raw_snippet="".join(self._active_metric.text_parts),
                    offset=self._last_offset,
                )
            )
            self._active_metric = None

        if self._active_row is not None:
            events.append(
                self._emit_error(
                    error_code="TRUNCATED_EOF",
                    detail=f"Unclosed <table_row period={self._active_row.period!r}> at EOF",
                    raw_snippet=f"row_seq={self._active_row.row_seq}",
                    offset=self._last_offset,
                )
            )
            self._active_row = None

        self._tag_stack.clear()
        self._state = FsmState.FINALIZED
        return events

    def snapshot(self) -> FsmSnapshot:
        return FsmSnapshot(
            filing_id=self._filing_id,
            fx_version=self._fx_version,
            state=self._state,
            nesting_depth=len(self._tag_stack),
            row_seq=self._row_seq,
            rows_emitted=self._rows_emitted,
            standalone_metrics_emitted=self._standalone_emitted,
            error_count=self._error_count,
            active_section=self._section_stack[-1],
            active_period=self._period_stack[-1],
        )

    def _handle_lexer_error(self, token: FigureToken, events: list[FsmEvent]) -> None:
        code = token.error_code.value if token.error_code else "MALFORMED_TAG"
        events.append(
            self._emit_error(
                error_code=code,
                detail=f"Lexer reported {code} at offset {token.start_offset}",
                raw_snippet=token.text,
                offset=token.start_offset,
            )
        )
        if self._active_row is not None:
            self._active_row.poisoned = True
            self._state = FsmState.RESYNC_ROW
        self._active_metric = None

    def _handle_text(self, token: FigureToken) -> None:
        if self._active_metric is None:
            return
        remaining = self._config.max_metric_text_chars - self._active_metric.text_len
        if remaining > 0:
            piece = token.text[:remaining]
            self._active_metric.text_parts.append(piece)
            self._active_metric.text_len += len(piece)

    def _handle_open_tag(self, token: FigureToken, events: list[FsmEvent]) -> None:
        tag = token.name

        if self._state == FsmState.RESYNC_ROW:
            if tag == "table_row":
                self._discard_poisoned_row()
                self._state = FsmState.NARRATIVE
            else:
                return

        if len(self._tag_stack) + 1 > self._config.max_nesting_depth:
            events.append(
                self._emit_error(
                    error_code="NESTING_LIMIT_EXCEEDED",
                    detail=(
                        f"Tag <{tag}> exceeds max_nesting_depth "
                        f"({self._config.max_nesting_depth})"
                    ),
                    raw_snippet=token.text,
                    offset=token.start_offset,
                )
            )
            if self._active_row is not None:
                self._active_row.poisoned = True
                self._state = FsmState.RESYNC_ROW
            self._active_metric = None
            return

        if tag == "table_row":
            if self._active_metric is not None:
                events.append(
                    self._emit_error(
                        error_code="UNCLOSED_TAG",
                        detail=f"Encountered <table_row> before closing <metric {self._active_metric.code!r}>",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                self._pop_tag_if_present("metric")
                self._active_metric = None
            if self._active_row is not None:
                events.append(
                    self._emit_error(
                        error_code="UNCLOSED_TAG",
                        detail="Nested or unclosed <table_row> detected; isolating prior row",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                self._pop_tag_if_present("table_row")
                self._active_row = None

            self._row_seq += 1
            period = token.attributes.get("period", self._period_stack[-1]).strip() or "UNSPECIFIED"
            section = token.attributes.get("section", self._section_stack[-1]).strip().lower() or "footnote"
            default_cur = token.attributes.get("currency", "").strip().upper()
            default_scale = token.attributes.get("scale", "").strip().lower()
            self._active_row = _ActiveRow(
                row_seq=self._row_seq,
                period=period,
                section=section,
                default_currency=default_cur,
                default_scale=default_scale,
                start_offset=token.start_offset,
            )
            self._tag_stack.append("table_row")
            self._state = FsmState.IN_TABLE_ROW
            return

        if tag == "metric":
            if self._active_metric is not None:
                events.append(
                    self._emit_error(
                        error_code="UNCLOSED_TAG",
                        detail=f"Nested <metric> while <metric {self._active_metric.code!r}> is still open",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                if self._active_row is not None:
                    self._active_row.poisoned = True
                    self._state = FsmState.RESYNC_ROW
                self._pop_tag_if_present("metric")
                self._active_metric = None
                return

            code = token.attributes.get("code", "").strip().upper()
            if not code:
                events.append(
                    self._emit_error(
                        error_code="MALFORMED_TAG",
                        detail="Missing required 'code' attribute on <metric>",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                if self._active_row is not None:
                    self._active_row.poisoned = True
                    self._state = FsmState.RESYNC_ROW
                return

            if self._active_row is not None:
                currency = (
                    token.attributes.get("currency", "").strip().upper()
                    or self._active_row.default_currency
                    or self._default_base_currency
                )
                scale = (
                    token.attributes.get("scale", "").strip().lower()
                    or self._active_row.default_scale
                    or "unit"
                )
                period = token.attributes.get("period", self._active_row.period).strip() or self._active_row.period
                section = self._active_row.section
                in_row = True
            else:
                currency = token.attributes.get("currency", "").strip().upper() or self._default_base_currency
                scale = token.attributes.get("scale", "").strip().lower() or "unit"
                period = token.attributes.get("period", self._period_stack[-1]).strip() or "UNSPECIFIED"
                section = token.attributes.get("section", self._section_stack[-1]).strip().lower() or "footnote"
                in_row = False

            self._active_metric = _ActiveMetric(
                code=code,
                currency=currency,
                scale=scale,
                period=period,
                section=section,
                in_table_row=in_row,
                start_offset=token.start_offset,
                attributes=dict(token.attributes),
            )
            self._tag_stack.append("metric")
            self._state = FsmState.IN_METRIC
            return

        if tag in _CONTAINER_TAGS:
            self._tag_stack.append(tag)
            sec_attr = token.attributes.get("section") or token.attributes.get("type")
            if sec_attr:
                self._section_stack.append(sec_attr.strip().lower())
            per_attr = token.attributes.get("period")
            if per_attr:
                self._period_stack.append(per_attr.strip())
            return

        # Track arbitrary tags on stack to guard nesting depth
        self._tag_stack.append(tag)

    def _handle_close_tag(self, token: FigureToken, events: list[FsmEvent]) -> None:
        tag = token.name

        if self._state == FsmState.RESYNC_ROW:
            if tag == "table_row":
                self._discard_poisoned_row()
                self._state = FsmState.NARRATIVE
            return

        if tag == "metric":
            if self._active_metric is None:
                events.append(
                    self._emit_error(
                        error_code="MISMATCHED_CLOSE_TAG",
                        detail="Encountered </metric> with no open <metric>",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                return

            if not self._tag_stack or self._tag_stack[-1] != "metric":
                events.append(
                    self._emit_error(
                        error_code="MISMATCHED_CLOSE_TAG",
                        detail=f"Expected </{self._tag_stack[-1] if self._tag_stack else 'NONE'}>, got </metric>",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
            self._pop_tag_if_present("metric")

            active = self._active_metric
            self._active_metric = None
            raw_val = "".join(active.text_parts).strip()

            if active.in_table_row and self._active_row is not None:
                item = RawMetricItem(
                    filing_id=self._filing_id,
                    row_seq=self._active_row.row_seq,
                    period=active.period,
                    section=active.section,
                    code=active.code,
                    currency=active.currency,
                    scale=active.scale,
                    raw_value_text=raw_val,
                    fx_version=self._fx_version,
                    in_table_row=True,
                    start_offset=active.start_offset,
                    end_offset=token.end_offset,
                    attributes=active.attributes,
                )
                if len(self._active_row.metrics) >= self._config.max_row_metrics:
                    events.append(
                        self._emit_error(
                            error_code="NESTING_LIMIT_EXCEEDED",
                            detail=f"Row exceeded max_row_metrics ({self._config.max_row_metrics})",
                            raw_snippet=token.text,
                            offset=token.start_offset,
                        )
                    )
                    self._active_row.poisoned = True
                    self._state = FsmState.RESYNC_ROW
                else:
                    self._active_row.metrics.append(item)
                    self._state = FsmState.IN_TABLE_ROW
            else:
                self._standalone_seq += 1
                item = RawMetricItem(
                    filing_id=self._filing_id,
                    row_seq=-self._standalone_seq,
                    period=active.period,
                    section=active.section,
                    code=active.code,
                    currency=active.currency,
                    scale=active.scale,
                    raw_value_text=raw_val,
                    fx_version=self._fx_version,
                    in_table_row=False,
                    start_offset=active.start_offset,
                    end_offset=token.end_offset,
                    attributes=active.attributes,
                )
                self._standalone_emitted += 1
                self._state = FsmState.NARRATIVE
                events.append(FsmEvent(kind=FsmEventKind.STANDALONE_METRIC, standalone_metric=item))
            return

        if tag == "table_row":
            if self._active_metric is not None:
                events.append(
                    self._emit_error(
                        error_code="UNCLOSED_TAG",
                        detail=f"Encountered </table_row> before closing <metric {self._active_metric.code!r}>",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                self._pop_tag_if_present("metric")
                self._active_metric = None
                if self._active_row is not None:
                    self._active_row.poisoned = True

            if self._active_row is None:
                events.append(
                    self._emit_error(
                        error_code="MISMATCHED_CLOSE_TAG",
                        detail="Encountered </table_row> without matching <table_row>",
                        raw_snippet=token.text,
                        offset=token.start_offset,
                    )
                )
                return

            self._pop_tag_if_present("table_row")
            completed = self._active_row
            self._active_row = None
            self._state = FsmState.NARRATIVE

            if not completed.poisoned:
                self._rows_emitted += 1
                row_obj = RawTableRow(
                    filing_id=self._filing_id,
                    row_seq=completed.row_seq,
                    period=completed.period,
                    section=completed.section,
                    default_currency=completed.default_currency,
                    default_scale=completed.default_scale,
                    fx_version=self._fx_version,
                    metrics=tuple(completed.metrics),
                    start_offset=completed.start_offset,
                    end_offset=token.end_offset,
                )
                events.append(FsmEvent(kind=FsmEventKind.TABLE_ROW_COMPLETE, table_row=row_obj))
            return

        if not self._tag_stack or self._tag_stack[-1] != tag:
            events.append(
                self._emit_error(
                    error_code="MISMATCHED_CLOSE_TAG",
                    detail=f"Mismatched closing tag </{tag}>",
                    raw_snippet=token.text,
                    offset=token.start_offset,
                )
            )
            return

        self._tag_stack.pop()
        if tag in _CONTAINER_TAGS:
            if len(self._section_stack) > 1:
                self._section_stack.pop()
            if len(self._period_stack) > 1:
                self._period_stack.pop()

    def _handle_self_closing_tag(self, token: FigureToken, events: list[FsmEvent]) -> None:
        if token.name == "metric":
            events.append(
                self._emit_error(
                    error_code="MALFORMED_TAG",
                    detail="Self-closing <metric/> carries no numeric payload",
                    raw_snippet=token.text,
                    offset=token.start_offset,
                )
            )

    def _discard_poisoned_row(self) -> None:
        self._active_metric = None
        self._active_row = None
        while self._tag_stack and self._tag_stack[-1] in ("metric", "table_row"):
            self._tag_stack.pop()

    def _pop_tag_if_present(self, tag: str) -> None:
        if tag in self._tag_stack:
            for idx in range(len(self._tag_stack) - 1, -1, -1):
                if self._tag_stack[idx] == tag:
                    del self._tag_stack[idx:]
                    return

    def _emit_error(
        self,
        error_code: str,
        detail: str,
        raw_snippet: str,
        offset: int,
    ) -> FsmEvent:
        self._error_count += 1
        row_seq = self._active_row.row_seq if self._active_row is not None else self._row_seq
        return FsmEvent(
            kind=FsmEventKind.FSM_ERROR,
            error=FsmErrorEvent(
                filing_id=self._filing_id,
                row_seq=row_seq,
                error_code=error_code,
                detail=detail,
                raw_snippet=raw_snippet,
                offset=offset,
                fx_version=self._fx_version,
            ),
        )
