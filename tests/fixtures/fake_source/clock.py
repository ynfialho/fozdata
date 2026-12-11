"""A deterministic clock for runner tests."""

from datetime import UTC, datetime, timedelta

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)


class FakeClock:
    """Wall clock, monotonic clock and randomness that advance on every read."""

    def __init__(self, now: datetime = NOW) -> None:
        self.wall = now
        self.ticks = 0.0
        self.bits = 0

    def now(self) -> datetime:
        self.wall += timedelta(seconds=1)
        return self.wall

    def monotonic(self) -> float:
        self.ticks += 0.5
        return self.ticks

    def random_bits(self) -> int:
        self.bits += 1
        return self.bits
