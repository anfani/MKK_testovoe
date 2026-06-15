import asyncio
import random
import uuid

from app.enums import GatewayOutcome


class GatewayEmulator:
    def __init__(
        self,
        success_rate: float = 0.9,
        delay_range: tuple[float, float] = (2.0, 5.0),
        rng: random.Random | None = None,
    ) -> None:
        self._success_rate = success_rate
        self._delay_range = delay_range
        self._rng = rng or random.Random()

    async def charge(self, payment_id: uuid.UUID) -> GatewayOutcome:
        await asyncio.sleep(self._rng.uniform(*self._delay_range))
        if self._rng.random() < self._success_rate:
            return GatewayOutcome.SUCCEEDED
        return GatewayOutcome.FAILED
