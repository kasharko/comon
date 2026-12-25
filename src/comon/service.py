from uuid import uuid4

from .observations import Arm, Connection, Observation, Outcome, Session, Stage
from .probes import Probe
from .timing import Timing


async def run_demo(probe: Probe) -> Observation:
    """Run one synthetic attempt with a disposable in-memory device ID."""
    try:
        if not probe.available():
            raise RuntimeError("Demo probe unavailable")
        spec = probe.describe()
        session = Session(
            uuid4(), {"probe": spec.id}, synthetic=True, preset_version="1"
        )
        start = probe.read_clock()
        values = await probe.measure()
        timing = Timing.capture(start, start, probe.read_clock())
        return session.observe(
            spec,
            Outcome.SUCCESS,
            Stage.COMPLETE,
            values,
            timing=timing,
            connection=Connection("demo", Arm.CONTROL),
        )
    finally:
        await probe.close()
