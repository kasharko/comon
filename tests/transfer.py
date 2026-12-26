"""Generate or check the synthetic recording exchanged by CI runners."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from comon.interchange import decode_observation
from comon.storage import open_store
from comon.storage.export import export_session
from comon.storage.importer import import_session


def main(operation: str, bundle: Path) -> None:
    fixture = Path(__file__).parent / "fixtures" / "observation-v1.json"
    sample = decode_observation(fixture.read_text(encoding="utf-8"))
    with TemporaryDirectory() as temp:
        directory = Path(temp) / "recording"
        if operation == "export":
            with open_store(directory) as store:
                store.create_session(sample.session, {})
                store.save(sample)
            export_session(directory, sample.session.session_id, bundle)
        elif operation == "import":
            key = import_session(bundle, directory)
            with open_store(directory) as store:
                assert store.session_status(key) == "completed"
                assert list(store.observations(key)) == [sample]
        else:
            raise ValueError("Expected export or import")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
