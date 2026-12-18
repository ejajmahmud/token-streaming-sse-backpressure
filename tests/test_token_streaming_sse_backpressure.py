"""Unit tests for token-streaming-sse-backpressure."""
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from token_streaming_sse_backpressure import (
    BackpressureConfig,
    BackpressureError,
    SseBackpressureBuffer,
)
from token_streaming_sse_backpressure.cli import main as cli_main


class TestTokenStreamingSseBackpressure(unittest.TestCase):
    def test_utf8_multibyte_boundary_safety(self) -> None:
        buf = SseBackpressureBuffer(BackpressureConfig(coalesce_target_bytes=64))
        rocket = "\U0001f680".encode("utf-8")  # 4 bytes
        buf.push_bytes(b"go " + rocket[:2], now_ms=10.0)
        frames_mid = buf.drain(now_ms=12.0)
        self.assertEqual(frames_mid[0].payload_text, "go ")
        buf.push_bytes(rocket[2:] + b" ok", now_ms=15.0)
        frames_end = buf.drain(now_ms=18.0, force_flush=True)
        self.assertEqual(frames_end[0].payload_text, "\U0001f680 ok")

    def test_watermark_pause_coalesce_and_resume(self) -> None:
        cfg = BackpressureConfig(high_watermark_bytes=20, low_watermark_bytes=8, coalesce_target_bytes=32)
        buf = SseBackpressureBuffer(cfg)
        self.assertFalse(buf.push_text("1234567890", now_ms=1.0))
        self.assertTrue(buf.push_text("abcdefghij", now_ms=2.0))
        self.assertTrue(buf.paused)
        frames = buf.drain(max_frames=4, now_ms=3.0)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].coalesced_tokens, 2)
        self.assertFalse(buf.paused)

    def test_keepalive_emitted_when_idle(self) -> None:
        buf = SseBackpressureBuffer(BackpressureConfig(keepalive_interval_ms=5000.0))
        buf.push_text("hi", now_ms=100.0)
        buf.drain(now_ms=100.0)
        frames = buf.drain(now_ms=5200.0)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].kind, "keepalive")
        self.assertEqual(frames[0].wire_bytes, b": keepalive\n\n")

    def test_overflow_and_invalid_utf8_raise(self) -> None:
        buf = SseBackpressureBuffer(BackpressureConfig(high_watermark_bytes=8, low_watermark_bytes=4, max_buffer_bytes=10))
        with self.assertRaises(BackpressureError):
            buf.push_text("0123456789abcdef")
        buf2 = SseBackpressureBuffer()
        with self.assertRaises(BackpressureError):
            buf2.push_bytes(b"\xff\xfe")

    def test_stats_track_coalesce_ratio_and_peak(self) -> None:
        buf = SseBackpressureBuffer(BackpressureConfig(coalesce_target_bytes=64))
        for tok in ("a", "b", "c", "d"):
            buf.push_text(tok, now_ms=1.0)
        buf.drain(now_ms=2.0)
        st = buf.stats()
        self.assertEqual(st.tokens_ingested, 4)
        self.assertEqual(st.frames_emitted, 1)
        self.assertEqual(st.coalesce_ratio, 4.0)

    def test_cli_demo_and_input_file(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--demo"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertTrue(parsed["demo"])
        self.assertGreaterEqual(len(parsed["frames"]), 2)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "stream.json"
            p.write_text(
                json.dumps({"events": [{"op": "push_text", "text": "ok", "now_ms": 1.0}, {"op": "drain", "now_ms": 2.0}]}),
                encoding="utf-8",
            )
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = cli_main(["--input", str(p)])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(out.getvalue())["frames"][0]["payload_text"], "ok")
