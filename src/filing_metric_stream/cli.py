from __future__ import annotations

import argparse
from decimal import Decimal
import json
from pathlib import Path
import sys
import tempfile

from .pipeline import FilingStreamPipeline, PipelineConfig
from .server import create_http_server
from .slice_bench import SliceBenchSuite

_FALLBACK_FILINGS: list[dict[str, str]] = [
    {
        "filing_id": "DEMO-SH600519-2025Q4",
        "issuer": "Guizhou Beverage Corp",
        "payload": (
            "附注一：资产负债表。\n"
            '<table_row period="2025Q4" section="balance_sheet" currency="CNY" scale="million">'
            '<metric code="ASSETS" currency="CNY" scale="million">¥125,400.50</metric>'
            '<metric code="LIABILITIES" currency="CNY" scale="million">¥42,150.25</metric>'
            '<metric code="EQUITY" currency="CNY" scale="million">¥83,250.25</metric>'
            "</table_row>\n"
            '现金附注：<metric code="CASH" currency="USD" scale="thousand">$1,000.00</metric>'
        ),
    }
]


def _load_demo_filings() -> list[dict[str, str]]:
    candidates = [
        Path.cwd() / "fixtures" / "sample_workload.json",
        Path(__file__).resolve().parents[2] / "fixtures" / "sample_workload.json",
    ]
    for path in candidates:
        if path.is_file():
            data = json.loads(path.read_text(encoding="utf-8"))
            filings = data.get("filings")
            if isinstance(filings, list) and filings:
                return filings
    return _FALLBACK_FILINGS


def run_demo() -> dict[str, object]:
    filings = _load_demo_filings()
    with tempfile.TemporaryDirectory(prefix="filing_demo_") as tmp_dir:
        pipeline = FilingStreamPipeline(PipelineConfig(data_dir=Path(tmp_dir)))
        try:
            filing_reports: list[dict[str, object]] = []
            for item in filings:
                fid = str(item["filing_id"])
                issuer = str(item.get("issuer", "UNKNOWN"))
                payload = str(item["payload"]).encode("utf-8")
                pipeline.open_filing(filing_id=fid, issuer=issuer)
                # Stream in 29-byte slices to cross UTF-8 & tag boundaries
                step = 29
                for idx in range(0, len(payload), step):
                    part = payload[idx : idx + step]
                    is_eof = (idx + step) >= len(payload)
                    pipeline.ingest_chunk(fid, part, eof=is_eof)
                filing_reports.append(pipeline.get_filing_metrics(fid))

            # Demonstrate cross-module FX version propagation invalidating an open session
            stale_id = "STALE-SESSION-2025Q4"
            pipeline.open_filing(filing_id=stale_id, issuer="CrossBorder Tech Ltd")
            pipeline.ingest_chunk(
                stale_id,
                b'<table_row period="2025Q4" section="income_statement" currency="USD" scale="thousand">',
                eof=False,
            )
            fx_update = pipeline.publish_fx_version(
                version_id="fx-2025Q4-v2-restated",
                base_currency="CNY",
                rates_to_base={
                    "CNY": Decimal("1.000000"),
                    "USD": Decimal("7.280000"),
                    "HKD": Decimal("0.935000"),
                },
                expected_active_revision=1,
                invalidate_stale=True,
            )
            stale_report = pipeline.get_filing_metrics(stale_id)

            return {
                "command": "demo",
                "journal_mode": pipeline.db.journal_mode(),
                "filings": filing_reports,
                "fx_version_propagation": {
                    "published_version": fx_update["fx_version"],
                    "invalidated_filings": fx_update["invalidated_filings"],
                    "stale_session_status": stale_report["session"]["status"],
                    "stale_session_anomalies": stale_report["anomalies"],
                },
            }
        finally:
            pipeline.close()


def run_bench(items: int, chunk_size: int) -> dict[str, object]:
    suite = SliceBenchSuite()
    metrics = suite.run_throughput_benchmark(items=items, chunk_size=chunk_size)
    return {
        "command": "bench",
        "metrics": metrics.to_dict(),
    }


def run_fuzz(seed: int, trials: int) -> dict[str, object]:
    suite = SliceBenchSuite()
    report = suite.run_adversarial_fuzz(seed=seed, random_trials=trials)
    return {
        "command": "fuzz",
        "report": report.to_dict(),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="filing_metric_stream",
        description="Streaming financial filing metric parser, FX/scale normalizer, and accounting identity checker.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run end-to-end streaming demo with FX version invalidation")

    p_bench = sub.add_parser("bench", help="Run throughput, P95 latency, and peak memory benchmark")
    p_bench.add_argument("--items", type=int, default=1500, help="Number of filing rows to stream")
    p_bench.add_argument("--chunk-size", type=int, default=512, help="Chunk size in bytes")

    p_fuzz = sub.add_parser("fuzz", help="Run cut-equivalence and malformed stream fuzzer")
    p_fuzz.add_argument("--seed", type=int, default=202611, help="Deterministic PRNG seed")
    p_fuzz.add_argument("--trials", type=int, default=6, help="Random cut trials per case")

    p_serve = sub.add_parser("serve", help="Start standard-library HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host address")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", default="", help="SQLite WAL data directory")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        print(json.dumps(run_demo(), ensure_ascii=False, indent=2))
        return 0

    if args.command == "bench":
        print(json.dumps(run_bench(items=args.items, chunk_size=args.chunk_size), ensure_ascii=False, indent=2))
        return 0

    if args.command == "fuzz":
        result = run_fuzz(seed=args.seed, trials=args.trials)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["report"]["all_cut_equivalent"] else 1

    if args.command == "serve":
        data_dir = Path(args.data_dir) if args.data_dir else None
        srv = create_http_server(host=args.host, port=args.port, data_dir=data_dir)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            srv.server_close()
            srv.pipeline.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
