from dataclasses import dataclass, field
from typing import Literal

from .probes import Probe


@dataclass(frozen=True)
class DemoSession:
    probe_id: str
    values: dict[str, int]
    synthetic: Literal[True] = field(default=True, init=False)


async def run_demo(probe: Probe) -> DemoSession:
    """Run a single synthetic operation and release the probe."""
    try:
        if not probe.available():
            raise RuntimeError("Demo probe unavailable")
        return DemoSession(probe.describe().id, await probe.measure())
    finally:
        await probe.close()
