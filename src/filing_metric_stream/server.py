from __future__ import annotations

import base64
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from urllib.parse import parse_qs, unquote, urlparse

from .pipeline import FilingStreamPipeline, PipelineConfig
from .report_feeder import FeederError
from .research_db import DbErrorCode, ResearchDbError

_CHUNKS_PATH_RE = re.compile(r"^/api/v1/filings/([^/]+)/chunks$")
_METRICS_PATH_RE = re.compile(r"^/api/v1/filings/([^/]+)/metrics$")
_SHEET_PATH_RE = re.compile(
    r"^/api/v1/filings/([^/]+)/(?:reconciliation|reconciliation-sheet|sheet|audit-sheet|gouji-dan)$"
)
_EVIDENCE_PATH_RE = re.compile(
    r"^/api/v1/filings/([^/]+)/(?:evidence|evidences|disclosures|disclosure|supplements|supplement|basis)$"
)
_SUPPLEMENT_CHUNKS_PATH_RE = re.compile(
    r"^/api/v1/filings/([^/]+)/(?:supplement-chunks|evidence-chunks|supplements/chunks|disclosure-chunks)$"
)
_SHEET_EVIDENCE_PATH_RE = re.compile(
    r"^/api/v1/filings/([^/]+)/reconciliation/(?:evidence|evidences|basis|disclosures?|supplements?)$"
)
_SHEET_PUBLISH_PATH_RE = re.compile(
    r"^/api/v1/filings/([^/]+)/(?:reconciliation|reconciliation-sheet|sheet)/publish$"
)

REGISTERED_ROUTES: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service liveness and active FX rule info"},
    {"method": "GET", "path": "/routes", "description": "Registered HTTP API route table"},
    {"method": "POST", "path": "/api/v1/filings", "description": "Open a new financial filing stream session"},
    {"method": "POST", "path": "/api/v1/filings/<id>/chunks", "description": "Ingest a stream chunk for a filing"},
    {"method": "GET", "path": "/api/v1/filings/<id>/metrics", "description": "Fetch committed metrics, anomalies and the reconciliation sheet"},
    {"method": "GET", "path": "/api/v1/filings/<id>/reconciliation", "description": "Fetch the versioned 勾稽单 (reconciliation sheet) with evidence status"},
    {"method": "GET", "path": "/api/v1/filings/<id>/evidence", "description": "List disclosure evidence visible at a sheet version"},
    {"method": "POST", "path": "/api/v1/filings/<id>/evidence", "description": "Submit late supplementary disclosure evidence (record/list/batch)"},
    {"method": "POST", "path": "/api/v1/filings/<id>/reconciliation/evidence", "description": "Nested alias for submitting reconciliation basis evidence"},
    {"method": "POST", "path": "/api/v1/filings/<id>/supplements", "description": "Submit supplement evidence JSON or streamed supplement chunks"},
    {"method": "POST", "path": "/api/v1/filings/<id>/supplement-chunks", "description": "Stream late supplementary-disclosure bytes with eof flag"},
    {"method": "POST", "path": "/api/v1/filings/<id>/reconciliation/publish", "description": "Publish a pinned reconciliation sheet snapshot"},
    {"method": "POST", "path": "/api/v1/fx-versions", "description": "Publish a new versioned FX and scale rule"},
]


class FilingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: FilingStreamPipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, FilingRequestHandler)


class FilingRequestHandler(BaseHTTPRequestHandler):
    server: FilingHTTPServer

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/healthz":
            rule = self.server.pipeline.active_fx_version()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "filing_metric_stream",
                    "active_fx_version": rule.version_id,
                    "active_fx_revision": rule.revision,
                    "base_currency": rule.base_currency,
                    "journal_mode": self.server.pipeline.db.journal_mode(),
                },
            )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": REGISTERED_ROUTES})
            return

        m_metrics = _METRICS_PATH_RE.match(path)
        if m_metrics:
            filing_id = unquote(m_metrics.group(1))
            try:
                result = self.server.pipeline.get_filing_metrics(filing_id)
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.OK, result)
            return

        m_sheet = _SHEET_PATH_RE.match(path)
        if m_sheet:
            filing_id = unquote(m_sheet.group(1))
            query = parse_qs(parsed.query)
            version_raw = query.get("version", query.get("sheet_version", [""]))[0]
            at_version: int | None = None
            if version_raw not in ("", "latest", "current"):
                try:
                    at_version = int(version_raw)
                except ValueError:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": {"code": "INVALID_VERSION", "message": f"Invalid sheet version {version_raw!r}"}},
                    )
                    return
            try:
                result = self.server.pipeline.get_reconciliation_sheet(filing_id, version=at_version)
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.OK, result)
            return

        m_ev_get = _EVIDENCE_PATH_RE.match(path) or _SHEET_EVIDENCE_PATH_RE.match(path)
        if m_ev_get:
            filing_id = unquote(m_ev_get.group(1))
            query = parse_qs(parsed.query)
            version_raw = query.get("version", query.get("sheet_version", [""]))[0]
            at_version: int | None = None
            if version_raw not in ("", "latest", "current"):
                try:
                    at_version = int(version_raw)
                except ValueError:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": {"code": "INVALID_VERSION", "message": f"Invalid sheet version {version_raw!r}"}},
                    )
                    return
            try:
                result = self.server.pipeline.list_evidence(filing_id, version=at_version)
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.OK, result)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": {"code": "NOT_FOUND", "message": f"Unknown route {path}"}})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        body = self._read_json_body()
        if body is None:
            return
        if not isinstance(body, dict) and not (
            _EVIDENCE_PATH_RE.match(path) or _SHEET_EVIDENCE_PATH_RE.match(path)
        ):
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": {"code": "INVALID_REQUEST", "message": "Expected a JSON object body"}},
            )
            return

        if path == "/api/v1/filings":
            filing_id = str(body.get("filing_id", "")).strip()
            issuer = str(body.get("issuer", "UNKNOWN")).strip()
            metadata = body.get("metadata") if isinstance(body.get("metadata"), dict) else {}
            if not filing_id:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": {"code": "INVALID_REQUEST", "message": "filing_id is required"}},
                )
                return
            try:
                res = self.server.pipeline.open_filing(
                    filing_id=filing_id,
                    issuer=issuer,
                    metadata={str(k): str(v) for k, v in metadata.items()},
                )
            except (ResearchDbError, FeederError) as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.CREATED, res)
            return

        m_chunks = _CHUNKS_PATH_RE.match(path)
        if m_chunks:
            filing_id = unquote(m_chunks.group(1))
            eof = bool(body.get("eof", False))
            if "chunk_base64" in body and body["chunk_base64"] is not None:
                try:
                    raw = base64.b64decode(str(body["chunk_base64"]))
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": {"code": "INVALID_BASE64", "message": str(exc)}},
                    )
                    return
            else:
                raw = str(body.get("chunk", "")).encode("utf-8")

            try:
                res = self.server.pipeline.ingest_chunk(filing_id=filing_id, payload=raw, eof=eof)
            except KeyError as exc:
                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": {"code": "SESSION_NOT_FOUND", "message": str(exc)}},
                )
                return
            except FeederError as exc:
                self._send_json(HTTPStatus.TOO_MANY_REQUESTS, {"error": exc.to_dict()})
                return
            except ResearchDbError as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.OK, res)
            return

        m_publish = _SHEET_PUBLISH_PATH_RE.match(path)
        if m_publish:
            filing_id = unquote(m_publish.group(1))
            version_raw = body.get("sheet_version", body.get("version"))
            at_version = int(version_raw) if version_raw is not None else None
            publisher = str(body.get("publisher", "research"))
            try:
                res = self.server.pipeline.publish_reconciliation_sheet(
                    filing_id, version=at_version, publisher=publisher
                )
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.CONFLICT
                    if exc.code == DbErrorCode.OPTIMISTIC_LOCK_CONFLICT
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.CREATED, res)
            return

        m_ev = _EVIDENCE_PATH_RE.match(path)
        m_sheet_ev = _SHEET_EVIDENCE_PATH_RE.match(path)
        if m_sheet_ev and not m_ev:
            filing_id = unquote(m_sheet_ev.group(1))
            try:
                res = self.server.pipeline.add_evidence(filing_id, body)
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            except ValueError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": {"code": "INVALID_EVIDENCE", "message": str(exc)}},
                )
                return
            self._send_json(HTTPStatus.CREATED, res)
            return

        if m_ev:
            filing_id = unquote(m_ev.group(1))
            chunk_like = (
                isinstance(body, dict)
                and (path.endswith("/supplements") or path.endswith("/supplement"))
                and ("chunk_base64" in body or "chunk" in body)
            )
            if chunk_like:
                eof = bool(body.get("eof", False))
                if "chunk_base64" in body and body["chunk_base64"] is not None:
                    try:
                        raw = base64.b64decode(str(body["chunk_base64"]))
                    except Exception as exc:
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {"error": {"code": "INVALID_BASE64", "message": str(exc)}},
                        )
                        return
                else:
                    raw = str(body.get("chunk", "")).encode("utf-8")
                try:
                    res = self.server.pipeline.ingest_supplement_chunk(
                        filing_id=filing_id, payload=raw, eof=eof
                    )
                except ResearchDbError as exc:
                    status = (
                        HTTPStatus.NOT_FOUND
                        if exc.code == DbErrorCode.SESSION_NOT_FOUND
                        else HTTPStatus.BAD_REQUEST
                    )
                    self._send_json(status, {"error": exc.to_dict()})
                    return
                self._send_json(HTTPStatus.OK, res)
                return
            try:
                res = self.server.pipeline.add_evidence(filing_id, body)
            except KeyError as exc:
                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": {"code": "SESSION_NOT_FOUND", "message": str(exc)}},
                )
                return
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            except ValueError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": {"code": "INVALID_EVIDENCE", "message": str(exc)}},
                )
                return
            self._send_json(HTTPStatus.CREATED, res)
            return

        m_sup_chunks = _SUPPLEMENT_CHUNKS_PATH_RE.match(path)
        if m_sup_chunks:
            filing_id = unquote(m_sup_chunks.group(1))
            eof = bool(body.get("eof", False))
            if "chunk_base64" in body and body["chunk_base64"] is not None:
                try:
                    raw = base64.b64decode(str(body["chunk_base64"]))
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": {"code": "INVALID_BASE64", "message": str(exc)}},
                    )
                    return
            else:
                raw = str(body.get("chunk", "")).encode("utf-8")
            try:
                res = self.server.pipeline.ingest_supplement_chunk(filing_id=filing_id, payload=raw, eof=eof)
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code == DbErrorCode.SESSION_NOT_FOUND
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.OK, res)
            return

        if path == "/api/v1/fx-versions":
            version_id = str(body.get("version_id", "")).strip()
            base_currency = str(body.get("base_currency", "CNY")).strip().upper()
            rates = body.get("rates_to_base")
            if not version_id or not isinstance(rates, dict):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": {"code": "INVALID_REQUEST", "message": "version_id and rates_to_base dict are required"}},
                )
                return
            expected_rev = body.get("expected_active_revision")
            tol = body.get("identity_tolerance", "0.01")
            invalidate_stale = bool(body.get("invalidate_stale", True))
            try:
                res = self.server.pipeline.publish_fx_version(
                    version_id=version_id,
                    base_currency=base_currency,
                    rates_to_base={str(k): str(v) for k, v in rates.items()},
                    identity_tolerance=str(tol),
                    expected_active_revision=int(expected_rev) if expected_rev is not None else None,
                    invalidate_stale=invalidate_stale,
                )
            except ResearchDbError as exc:
                status = (
                    HTTPStatus.CONFLICT
                    if exc.code in (DbErrorCode.OPTIMISTIC_LOCK_CONFLICT, DbErrorCode.FX_VERSION_EXISTS)
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, {"error": exc.to_dict()})
                return
            self._send_json(HTTPStatus.CREATED, res)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": {"code": "NOT_FOUND", "message": f"Unknown route {path}"}})

    def _read_json_body(self) -> dict[str, object] | None:
        raw_len = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_len)
        except ValueError:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": {"code": "INVALID_CONTENT_LENGTH", "message": "Malformed Content-Length"}},
            )
            return None
        if length < 0 or length > 2_000_000:
            self._send_json(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                {"error": {"code": "PAYLOAD_TOO_LARGE", "message": "Request body exceeds limit"}},
            )
            return None
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": {"code": "INVALID_JSON", "message": str(exc)}},
            )
            return None
        if not isinstance(parsed, (dict, list)):
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": {"code": "INVALID_JSON", "message": "Expected a JSON object or array body"}},
            )
            return None
        return parsed

    def _send_json(self, status: HTTPStatus, payload: dict[str, object]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    data_dir: Path | None = None,
) -> FilingHTTPServer:
    pipeline = FilingStreamPipeline(PipelineConfig(data_dir=data_dir))
    return FilingHTTPServer((host, port), pipeline)
