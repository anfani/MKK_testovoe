import random
import uuid

import pytest

from app.enums import GatewayOutcome
from app.services.gateway import GatewayEmulator


async def test_always_succeeds_with_rate_1() -> None:
    gateway = GatewayEmulator(success_rate=1.0, delay_range=(0, 0), rng=random.Random(42))
    for _ in range(20):
        assert await gateway.charge(uuid.uuid4()) == GatewayOutcome.SUCCEEDED


async def test_always_fails_with_rate_0() -> None:
    gateway = GatewayEmulator(success_rate=0.0, delay_range=(0, 0), rng=random.Random(42))
    for _ in range(20):
        assert await gateway.charge(uuid.uuid4()) == GatewayOutcome.FAILED


async def test_never_raises_on_decline() -> None:
    gateway = GatewayEmulator(success_rate=0.0, delay_range=(0, 0))
    assert await gateway.charge(uuid.uuid4()) == GatewayOutcome.FAILED


async def test_delay_stays_within_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    delays: list[float] = []

    async def capture_sleep(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr("app.services.gateway.asyncio.sleep", capture_sleep)
    gateway = GatewayEmulator(delay_range=(2.0, 5.0), rng=random.Random(7))
    for _ in range(20):
        await gateway.charge(uuid.uuid4())

    assert len(delays) == 20
    assert all(2.0 <= d <= 5.0 for d in delays)
