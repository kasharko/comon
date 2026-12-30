"""Generate and verify the synthetic bundles exchanged by Windows and Linux CI."""

import json
import sys
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from comon.configuration import ExecutionMetadata, parse_configuration
from comon.interchange import decode_observation
from comon.observations import Arm, Connection, Observation, Outcome, Stage
from comon.storage import Suppression, open_store
from comon.storage.export import export_session
from comon.storage.importer import import_session
from comon.timing import FakeClock, Timing

FIXTURES = Path(__file__).parent / "fixtures"
LEGACY = FIXTURES / "transfer-9ed77c0"


def selective_rows(
    sample: Observation, key: UUID, config_hash: str
) -> list[Observation]:
    metadata = replace(
        sample.session, session_id=key, config_hash=config_hash, schema_version="1.1"
    )
    clock = FakeClock()
    due = clock.read()
    clock.advance(10)
    first = replace(
        sample,
        session=metadata,
        connection=Connection("demo", Arm.CONTROL),
        metrics=(sample.metrics[1],),
        timing=Timing.capture(due, due, clock.read()),
    )
    start = clock.read()
    clock.advance(15)
    retry = replace(
        first,
        sequence=2,
        attempt=2,
        retry_of_sequence=1,
        outcome=Outcome.SUCCESS,
        last_stage=Stage.COMPLETE,
        metrics=(replace(first.metrics[0], value=15),),
        timing=Timing.capture(due, start, clock.read()),
    )
    clock.advance(5000 - clock.now_ms)
    missed = clock.read()
    clock.suspend(100)
    skipped = replace(
        first,
        sequence=3,
        outcome=Outcome.SKIPPED,
        last_stage=Stage.NONE,
        timing=replace(
            Timing.capture(missed), flags=Timing.capture(missed, clock.read()).flags
        ),
    )
    return [first, retry, skipped]


def verify(
    bundle: Path,
    root: Path,
    rows: list[Observation],
    policy: ExecutionMetadata | None,
    status: str,
) -> None:
    key = rows[0].session.session_id
    copy = root / "exported-again"
    for source, destination in ((bundle, root / "first"), (copy, root / "second")):
        imported = import_session(source, destination)
        assert imported == key
        with open_store(destination) as store:
            assert store.session_status(key) == status
            assert store.execution_metadata(key) == policy
            assert list(store.observations(key)) == rows
        if source == bundle:
            export_session(destination, key, copy)
            for name in ("observations.jsonl", "events.jsonl"):
                assert (copy / name).read_bytes() == (bundle / name).read_bytes()

    events = [
        json.loads(line) for line in (copy / "events.jsonl").read_bytes().splitlines()
    ]
    if policy is None:
        assert len(events) == 1
        assert events[0]["details"]["retry_of_sequence"] == 1
    else:
        metadata, gap, overflow = events
        assert metadata["kind"] == "execution_metadata"
        assert gap["kind"] == overflow["kind"] == "suppression"
        assert gap["details"]["sequence"] == 3
        assert overflow["details"]["reason"] == "writer_full"
        assert overflow["details"]["count"] == 3
        assert overflow["details"]["sequence"] is None
        assert overflow["details"]["retry_of_sequence"] is None


def main(operation: str, exchange: Path) -> None:
    if operation == "export":
        exchange.mkdir()
    elif operation != "import":
        raise ValueError("Expected export or import")

    sample = decode_observation(
        (FIXTURES / "observation-v1.json").read_text(encoding="utf-8")
    )
    config = parse_configuration("""{
        "schema_version": "1.0",
        "targets": [{"id": "site", "host": "site.example.com", "families": [4]}],
        "probes": [
            {"id": "demo", "retain": ["demo.total"], "max_attempts": 2},
            {"id": "tcp", "targets": ["site"]}
        ]
    }""")
    for name, controls in (("legacy", None), ("empty", ()), ("selected", ("site",))):
        bundle = exchange / name
        with TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / "recording"
            if controls is None:
                if operation == "export":
                    key = import_session(LEGACY, directory)
                    export_session(directory, key, bundle)
                else:
                    verify(bundle, root, [sample], None, "completed")
                continue

            policy = ExecutionMetadata(schema_version="1.0", control_targets=controls)
            key = UUID(int=3 if not controls else 4, version=4)
            rows = selective_rows(sample, key, config.config_hash)
            if operation == "import":
                verify(
                    bundle,
                    root,
                    rows,
                    policy,
                    "interrupted" if controls else "completed",
                )
                continue
            first, retry, skipped = rows
            now = skipped.timing.scheduled_utc
            gap = Suppression(
                first.session, now, "suspend", "demo", None, None, 5000, skipped=skipped
            )
            overflow = Suppression(
                first.session, now, "writer_full", "tcp", "site", 4, 0, count=3
            )
            with open_store(directory) as store:
                store.create_session(
                    first.session,
                    config.snapshot(),
                    execution=(first.timing.scheduled_utc, policy),
                )
                store.save_batch([first, retry, gap, overflow])
                if controls:
                    store._finish("interrupted")
            export_session(directory, key, bundle)


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
