"""UTF-8 safe SSE token coalescing buffer with watermarks and keepalive heartbeats."""
import codecs
import json
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Mapping, Optional, Sequence


class BackpressureError(ValueError):
    """Raised when SSE backpressure configuration or buffer limits are violated."""


@dataclass(frozen=True)
class BackpressureConfig:
    """Thresholds and framing settings for SSE token backpressure control."""

    high_watermark_bytes: int = 4096
    low_watermark_bytes: int = 1024
    max_buffer_bytes: int = 65536
    coalesce_target_bytes: int = 512
    keepalive_interval_ms: float = 15000.0
    event_name: str = "token"

    def __post_init__(self) -> None:
        if not (0 < self.low_watermark_bytes <= self.high_watermark_bytes <= self.max_buffer_bytes):
            raise BackpressureError("Watermarks must satisfy 0 < low <= high <= max_buffer_bytes")
        if self.coalesce_target_bytes <= 0:
            raise BackpressureError("coalesce_target_bytes must be positive")
        if self.keepalive_interval_ms <= 0:
            raise BackpressureError("keepalive_interval_ms must be positive")


@dataclass(frozen=True)
class SseFrame:
    """Rendered SSE frame ready to write to the transport socket."""

    frame_id: Optional[int]
    kind: str  # "data" | "keepalive" | "done"
    payload_text: str
    wire_bytes: bytes
    coalesced_tokens: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "kind": self.kind,
            "payload_text": self.payload_text,
            "wire_size": len(self.wire_bytes),
            "coalesced_tokens": self.coalesced_tokens,
        }


@dataclass(frozen=True)
class StreamStats:
    """Summary of SSE transport buffering, coalescing, and backpressure events."""

    tokens_ingested: int
    bytes_ingested: int
    frames_emitted: int
    keepalives_emitted: int
    backpressure_transitions: int
    peak_buffered_bytes: int
    coalesce_ratio: float
    paused: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tokens_ingested": self.tokens_ingested,
            "bytes_ingested": self.bytes_ingested,
            "frames_emitted": self.frames_emitted,
            "keepalives_emitted": self.keepalives_emitted,
            "backpressure_transitions": self.backpressure_transitions,
            "peak_buffered_bytes": self.peak_buffered_bytes,
            "coalesce_ratio": round(self.coalesce_ratio, 4),
            "paused": self.paused,
        }


class SseBackpressureBuffer:
    """Stateful SSE buffer supporting UTF-8 boundary holdback, coalescing, and watermarks."""

    def __init__(self, config: Optional[BackpressureConfig] = None) -> None:
        self.config = config or BackpressureConfig()
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
        self._pending_utf8_bytes = 0
        self._queue: Deque[str] = deque()
        self._queued_bytes = 0
        self._paused = False
        self._next_id = 1
        self._last_emit_ms = 0.0
        self._tokens_ingested = 0
        self._bytes_ingested = 0
        self._frames_emitted = 0
        self._keepalives_emitted = 0
        self._bp_transitions = 0
        self._peak_bytes = 0

    @property
    def paused(self) -> bool:
        return self._paused

    @property
    def buffered_bytes(self) -> int:
        return self._queued_bytes + self._pending_utf8_bytes

    def push_bytes(self, raw_chunk: bytes, now_ms: float = 0.0) -> bool:
        """Ingest raw token bytes safely across UTF-8 multibyte boundaries; returns True if paused."""
        if not isinstance(raw_chunk, (bytes, bytearray)):
            raise BackpressureError("raw_chunk must be bytes")
        if self.buffered_bytes + len(raw_chunk) > self.config.max_buffer_bytes:
            raise BackpressureError("SSE buffer overflow: consumer stalled past max_buffer_bytes")

        self._tokens_ingested += 1
        self._bytes_ingested += len(raw_chunk)
        try:
            decoded = self._decoder.decode(bytes(raw_chunk), final=False)
        except UnicodeDecodeError as exc:
            raise BackpressureError(f"Invalid UTF-8 sequence in token stream: {exc}") from exc

        self._pending_utf8_bytes = len(self._decoder.getstate()[0])
        if decoded:
            self._queue.append(decoded)
            self._queued_bytes += len(decoded.encode("utf-8"))

        if self.buffered_bytes > self._peak_bytes:
            self._peak_bytes = self.buffered_bytes

        if not self._paused and self.buffered_bytes >= self.config.high_watermark_bytes:
            self._paused = True
            self._bp_transitions += 1

        if self._last_emit_ms == 0.0 and now_ms > 0.0:
            self._last_emit_ms = now_ms
        return self._paused

    def push_text(self, text: str, now_ms: float = 0.0) -> bool:
        """Convenience helper for string token deltas."""
        return self.push_bytes(text.encode("utf-8"), now_ms=now_ms)

    def _format_data_frame(self, text: str, count: int) -> SseFrame:
        fid = self._next_id
        self._next_id += 1
        data_json = json.dumps({"delta": text}, ensure_ascii=False)
        wire = f"id: {fid}\nevent: {self.config.event_name}\ndata: {data_json}\n\n".encode("utf-8")
        return SseFrame(frame_id=fid, kind="data", payload_text=text, wire_bytes=wire, coalesced_tokens=count)

    def drain(self, max_frames: int = 8, now_ms: float = 0.0, force_flush: bool = False) -> List[SseFrame]:
        """Coalesce queued token deltas into SSE frames up to max_frames or emit keepalive if idle."""
        if max_frames <= 0:
            raise BackpressureError("max_frames must be positive")
        if force_flush:
            tail = self._decoder.decode(b"", final=True)
            self._pending_utf8_bytes = 0
            if tail:
                self._queue.append(tail)
                self._queued_bytes += len(tail.encode("utf-8"))

        frames: List[SseFrame] = []
        while self._queue and len(frames) < max_frames:
            parts: List[str] = []
            chunk_bytes = 0
            tok_count = 0
            target = self.config.coalesce_target_bytes if (self._paused or len(self._queue) > 1) else 1
            while self._queue and (chunk_bytes < target or tok_count == 0):
                nxt = self._queue[0]
                nxt_len = len(nxt.encode("utf-8"))
                if tok_count > 0 and chunk_bytes + nxt_len > self.config.coalesce_target_bytes:
                    break
                self._queue.popleft()
                self._queued_bytes -= nxt_len
                parts.append(nxt)
                chunk_bytes += nxt_len
                tok_count += 1
            merged = "".join(parts)
            frames.append(self._format_data_frame(merged, tok_count))
            self._frames_emitted += 1
            self._last_emit_ms = now_ms

        if not frames and (now_ms - self._last_emit_ms) >= self.config.keepalive_interval_ms:
            ka = SseFrame(frame_id=None, kind="keepalive", payload_text="", wire_bytes=b": keepalive\n\n", coalesced_tokens=0)
            frames.append(ka)
            self._keepalives_emitted += 1
            self._last_emit_ms = now_ms

        if self._paused and self.buffered_bytes <= self.config.low_watermark_bytes:
            self._paused = False

        return frames

    def stats(self) -> StreamStats:
        ratio = (self._tokens_ingested / self._frames_emitted) if self._frames_emitted > 0 else 1.0
        return StreamStats(
            tokens_ingested=self._tokens_ingested,
            bytes_ingested=self._bytes_ingested,
            frames_emitted=self._frames_emitted,
            keepalives_emitted=self._keepalives_emitted,
            backpressure_transitions=self._bp_transitions,
            peak_buffered_bytes=self._peak_bytes,
            coalesce_ratio=ratio,
            paused=self._paused,
        )


def simulate_stream_session(events: Sequence[Mapping[str, Any]], config: Optional[BackpressureConfig] = None) -> Dict[str, Any]:
    """Replay a timed sequence of push/drain operations and return frames + stats."""
    buf = SseBackpressureBuffer(config)
    emitted: List[Dict[str, Any]] = []
    for ev in events:
        op = ev["op"]
        now_ms = float(ev.get("now_ms", 0.0))
        if op == "push_hex":
            buf.push_bytes(bytes.fromhex(str(ev["hex"])), now_ms=now_ms)
        elif op == "push_text":
            buf.push_text(str(ev["text"]), now_ms=now_ms)
        elif op == "drain":
            for frame in buf.drain(max_frames=int(ev.get("max_frames", 8)), now_ms=now_ms, force_flush=bool(ev.get("flush", False))):
                emitted.append(frame.to_dict())
        else:
            raise BackpressureError(f"Unknown event op: {op}")
    return {"frames": emitted, "stats": buf.stats().to_dict()}
