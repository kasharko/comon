"""Exercise the same multi-session exchange used by the two CI runners."""

import hashlib
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from transfer import main

from comon.storage.importer import import_session


class TransferTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.exchange = self.root / "exchange"
        main("export", self.exchange)

    def test_round_trip_all_policies(self):
        self.assertEqual(
            {p.name for p in self.exchange.iterdir()}, {"legacy", "empty", "selected"}
        )
        main("import", self.exchange)

    def test_corrupt_selective_bundle_never_publishes(self):
        bundle = self.exchange / "selected"
        path = bundle / "observations.jsonl"
        manifest = bundle / "manifest.json"
        data = json.loads(manifest.read_bytes())
        rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        for change in ({"metrics": []}, {"retry_of_sequence": 2}):
            with self.subTest(change=change):
                altered = [rows[0], {**rows[1], **change}, *rows[2:]]
                raw = b"".join(json.dumps(row).encode() + b"\n" for row in altered)
                path.write_bytes(raw)
                data["files"][path.name].update(
                    bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()
                )
                manifest.write_text(json.dumps(data), encoding="utf-8")
                with self.assertRaises(ValueError):
                    import_session(bundle, self.root / "offline")
                self.assertEqual(list(self.root.iterdir()), [self.exchange])
