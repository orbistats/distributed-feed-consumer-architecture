"""Bounded retry policy."""
from dataclasses import dataclass
import asyncio

@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay: float = 0.01
    max_delay: float = 0.25

    def delay_for(self, failed_attempt: int) -> float:
        if failed_attempt < 1:
            raise ValueError("failed_attempt must be >= 1")
        return min(self.max_delay, self.base_delay * (2 ** (failed_attempt - 1)))

    async def wait(self, failed_attempt: int) -> None:
        await asyncio.sleep(self.delay_for(failed_attempt))
