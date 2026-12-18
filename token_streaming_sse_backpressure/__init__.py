"""Token Streaming SSE Backpressure: coalesces SSE token deltas with UTF-8 boundary safety."""
from .core import (
    BackpressureConfig,
    BackpressureError,
    SseBackpressureBuffer,
    SseFrame,
    StreamStats,
    simulate_stream_session,
)

__version__ = "0.1.0"
__all__ = [
    "BackpressureConfig",
    "BackpressureError",
    "SseBackpressureBuffer",
    "SseFrame",
    "StreamStats",
    "simulate_stream_session",
]
