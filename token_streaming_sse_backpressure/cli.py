"""CLI entrypoint for token-streaming-sse-backpressure."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import BackpressureConfig, BackpressureError, simulate_stream_session


def _demo_events() -> List[Dict[str, Any]]:
    return [
        {"op": "push_hex", "hex": "48656c6c6f20f09f", "now_ms": 10.0},
        {"op": "push_hex", "hex": "9a8020", "now_ms": 15.0},
        {"op": "push_text", "text": "fast-", "now_ms": 20.0},
        {"op": "push_text", "text": "token-", "now_ms": 25.0},
        {"op": "push_text", "text": "stream!", "now_ms": 30.0},
        {"op": "drain", "max_frames": 2, "now_ms": 35.0},
        {"op": "drain", "max_frames": 2, "now_ms": 16000.0},
    ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="token-streaming-sse-backpressure",
        description="Simulate UTF-8 safe SSE token coalescing and backpressure buffering.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in SSE backpressure demo")
    parser.add_argument("--input", type=str, help="Path to JSON file with {config?, events}")
    args = parser.parse_args(argv)

    if args.demo:
        cfg = BackpressureConfig(high_watermark_bytes=32, low_watermark_bytes=12, coalesce_target_bytes=64, keepalive_interval_ms=10000.0)
        res = simulate_stream_session(_demo_events(), cfg)
        print(json.dumps({"demo": True, **res}, indent=2))
        return 0

    if not args.input:
        parser.error("Provide --input <file.json> or --demo")

    try:
        raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
        c_raw = raw.get("config", {})
        cfg = BackpressureConfig(**c_raw) if c_raw else BackpressureConfig()
        res = simulate_stream_session(raw["events"], cfg)
    except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError, BackpressureError) as exc:
        print(json.dumps({"error": str(exc)}, indent=2), file=sys.stderr)
        return 1

    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
