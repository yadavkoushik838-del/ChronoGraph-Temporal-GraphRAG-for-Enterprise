from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Literal


CircuitState = Literal["closed", "open", "half_open"]


@dataclass
class _ProviderCircuit:
    state: CircuitState = "closed"
    consecutive_failures: int = 0
    opened_at: float | None = None
    last_failure_reason: str | None = None
    total_trips: int = 0
    half_open_probe_in_flight: bool = False


class CircuitBreaker:
    """Thread-safe per-provider circuit breaker preventing cascading stalls."""

    def __init__(
        self,
        *,
        failure_threshold: int = 3,
        recovery_timeout_seconds: float = 30.0,
    ) -> None:
        self.failure_threshold = max(1, int(failure_threshold))
        self.recovery_timeout_seconds = max(0.05, float(recovery_timeout_seconds))
        self._lock = threading.Lock()
        self._circuits: dict[str, _ProviderCircuit] = {}

    def allow_request(self, provider: str) -> bool:
        with self._lock:
            entry = self._circuits.setdefault(provider, _ProviderCircuit())
            if entry.state == "closed":
                return True
            if entry.state == "open":
                elapsed = time.monotonic() - (entry.opened_at or 0.0)
                if elapsed >= self.recovery_timeout_seconds:
                    entry.state = "half_open"
                    entry.half_open_probe_in_flight = True
                    return True
                return False
            # half_open: allow a single probe until it resolves
            if not entry.half_open_probe_in_flight:
                entry.half_open_probe_in_flight = True
                return True
            return False

    def record_success(self, provider: str) -> None:
        with self._lock:
            entry = self._circuits.setdefault(provider, _ProviderCircuit())
            entry.state = "closed"
            entry.consecutive_failures = 0
            entry.opened_at = None
            entry.last_failure_reason = None
            entry.half_open_probe_in_flight = False

    def record_failure(self, provider: str, reason: str = "") -> CircuitState:
        with self._lock:
            entry = self._circuits.setdefault(provider, _ProviderCircuit())
            entry.half_open_probe_in_flight = False
            entry.consecutive_failures += 1
            entry.last_failure_reason = reason[:200] if reason else entry.last_failure_reason
            if entry.state == "half_open" or entry.consecutive_failures >= self.failure_threshold:
                if entry.state != "open":
                    entry.total_trips += 1
                entry.state = "open"
                entry.opened_at = time.monotonic()
            return entry.state

    def reset(self, provider: str | None = None) -> None:
        with self._lock:
            if provider is None:
                self._circuits.clear()
            else:
                self._circuits.pop(provider, None)

    def snapshot(self) -> dict[str, dict[str, object]]:
        now = time.monotonic()
        with self._lock:
            out: dict[str, dict[str, object]] = {}
            for prov, entry in sorted(self._circuits.items()):
                remaining = 0.0
                if entry.state == "open" and entry.opened_at is not None:
                    remaining = max(0.0, self.recovery_timeout_seconds - (now - entry.opened_at))
                out[prov] = {
                    "state": entry.state,
                    "consecutive_failures": entry.consecutive_failures,
                    "total_trips": entry.total_trips,
                    "retry_after_seconds": round(remaining, 2),
                    "last_failure_reason": entry.last_failure_reason,
                }
            return out
