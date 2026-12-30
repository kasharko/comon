import json
import unittest
from pathlib import Path
from unittest.mock import patch

from comon.budgets import DiskSpace, estimate_resources, preview_recording
from comon.configuration import parse_configuration

MIB = 1024**2
DISK = DiskSpace(total=8192 * MIB, free=4096 * MIB)


def config(probes=None, **changes):
    return parse_configuration(
        json.dumps(
            {
                "schema_version": "1.0",
                "probes": [{"id": "demo"}] if probes is None else probes,
                **changes,
            }
        )
    )


def tcp(duration=3600, attempts=1, **changes):
    return config(
        [{"id": "tcp", "targets": ["a", "b"], "max_attempts": attempts}],
        targets=[
            {"id": key, "host": key + ".example.com", "families": [4]}
            for key in ("a", "b")
        ],
        duration_s=duration,
        **changes,
    )


class BudgetTests(unittest.TestCase):
    def test_worked_example_and_separate_storage(self):
        result = estimate_resources(tcp(), DISK)
        self.assertTrue(result.fits)
        self.assertEqual(result.plan.scheduled_measurements, 360)
        high = result.conservative
        self.assertEqual(high.payload_bytes, 360 * 400)
        self.assertEqual(high.payload_bytes + high.payload_bytes // 2, 216000)
        self.assertGreater(high.index_bytes, 0)
        self.assertGreater(high.database_bytes, 216000 + high.index_bytes)
        self.assertGreater(high.export_bytes, high.database_bytes)
        self.assertGreater(high.wal_bytes, 0)
        self.assertGreater(high.log_bytes, 0)
        self.assertEqual(
            high.peak_bytes,
            high.database_bytes
            + high.wal_bytes
            + high.log_bytes
            + high.export_bytes
            + MIB,
        )
        self.assertGreater(high.database_bytes, result.scheduled.database_bytes)

    def test_traffic_includes_lookups_and_retries(self):
        result = estimate_resources(tcp(attempts=2), DISK)
        self.assertEqual(result.scheduled.traffic_bytes, 360 * (1024 + 512))
        self.assertEqual(result.conservative.traffic_bytes, 720 * (1024 + 512))
        self.assertEqual(result.conservative.payload_bytes, 720 * 400)
        self.assertEqual(
            result.conservative.daily_traffic_bytes, result.conservative.traffic_bytes
        )

    def test_wal_window_includes_lookup_suppressions_and_retries(self):
        for duration, releases in ((1, 1), (60, 3), (61, 3)):
            with self.subTest(duration=duration):
                result = preview_recording(tcp(duration, attempts=2), Path("."))
                costs = result["assumptions"]
                base = costs["wal_base_bytes"]
                # Each of two targets can write a lookup event and a TCP row.
                writes = 2 * releases * 2 * costs["wal_bytes_per_write"]
                self.assertEqual(result["scheduled"]["wal_bytes"], base + writes)
                self.assertEqual(
                    result["conservative"]["wal_bytes"], (base + 2 * writes) * 3 // 2
                )

    def test_daily_limit_is_not_whole_run_limit(self):
        day = estimate_resources(tcp(86400), DISK).conservative.traffic_bytes
        plan = tcp(2 * 86400, daily_traffic_bytes=day)
        result = estimate_resources(plan, DISK)
        self.assertTrue(result.fits)
        self.assertEqual(result.conservative.traffic_bytes, 2 * day)
        self.assertEqual(result.conservative.daily_traffic_bytes, day)
        self.assertIn(
            "daily_traffic",
            estimate_resources(
                tcp(86401, daily_traffic_bytes=day - 1), DISK
            ).violations,
        )

    def test_smaller_duration_is_verified_and_does_not_change_config(self):
        request = tcp(attempts=2, daily_traffic_bytes=6144)
        result = estimate_resources(request, DISK)
        self.assertFalse(result.fits)
        self.assertEqual(request.duration_s, 3600)
        self.assertEqual(result.suggested_duration_s, 20)
        self.assertTrue(
            estimate_resources(tcp(20, 2, daily_traffic_bytes=6144), DISK).fits
        )
        self.assertIsNone(
            estimate_resources(tcp(daily_traffic_bytes=1), DISK).suggested_duration_s
        )

    def test_disk_reserve_and_temporary_space(self):
        size = estimate_resources(tcp(), DISK).conservative.peak_bytes
        for total, reserve in [(4096 * MIB, 512 * MIB), (20000 * MIB, 1000 * MIB)]:
            with self.subTest(total=total):
                disk = DiskSpace(total=total, free=size + reserve)
                self.assertIn("disk", estimate_resources(tcp(), disk).violations)
                self.assertTrue(
                    estimate_resources(
                        tcp(), DiskSpace(total=total, free=size + reserve + 1)
                    ).fits
                )
                self.assertTrue(estimate_resources(tcp(), disk, export_disk=DISK).fits)
                self.assertIn(
                    "export_disk",
                    estimate_resources(
                        tcp(), DISK, export_disk=DiskSpace(total=total, free=reserve)
                    ).violations,
                )

    def test_caps_are_independent(self):
        self.assertIn(
            "recording_limit",
            estimate_resources(config(recording_limit_bytes=1), DISK).violations,
        )
        with patch("comon.budgets.MAX_EXPORT_BYTES", 100):
            self.assertEqual(
                estimate_resources(config(), DISK).violations, ("export_size",)
            )
        with patch("comon.budgets.MAX_RECORDS", 100):
            self.assertIn(
                "export_records", estimate_resources(config(), DISK).violations
            )

    def test_retention_reduces_storage_only(self):
        full = estimate_resources(config(), DISK)
        reduced = estimate_resources(config([{"id": "demo", "retain": []}]), DISK)
        self.assertLess(
            reduced.conservative.database_bytes, full.conservative.database_bytes
        )
        self.assertLess(
            reduced.conservative.export_bytes, full.conservative.export_bytes
        )
        self.assertEqual(reduced.conservative.traffic_bytes, 0)
        self.assertEqual(
            full.plan.scheduled_operations, reduced.plan.scheduled_operations
        )

    def test_offline_has_no_attempts(self):
        result = estimate_resources(config([]), DISK)
        self.assertEqual(result.conservative.traffic_bytes, 0)
        self.assertEqual(result.conservative.payload_bytes, 0)
        self.assertEqual(result.plan.max_attempts, 0)

    def test_execution_metadata_counts_toward_export_budget(self):
        settings = config(duration_s=1)
        with patch("comon.budgets.MAX_RECORDS", 1):
            estimate = estimate_resources(settings, DISK)
            self.assertEqual(estimate.violations, ("export_records",))
        preview = preview_recording(config([]), Path("."))
        self.assertGreaterEqual(
            preview["scheduled"]["export_bytes"],
            preview["assumptions"]["manifest_bytes"] + 1024,
        )

    def test_preview_identifies_sources_and_is_serializable(self):
        with (
            patch("socket.getaddrinfo", side_effect=AssertionError),
            patch("shutil.disk_usage", return_value=DISK) as usage,
        ):
            data = preview_recording(tcp(), Path("."), export_directory=Path("."))
        usage.assert_called_once()
        self.assertEqual(data["disk"]["free"], DISK.free)
        self.assertEqual(data["disk"]["source"], "measured")
        self.assertEqual(data["estimate_source"], "provisional")
        self.assertIsNone(data["observed_traffic_bytes"])
        self.assertIsNone(data["cpu_percent"])
        self.assertEqual(data["scheduled_measurements"], 360)
        self.assertEqual(data["duration_s"], 3600)
        self.assertEqual(data["daily_traffic_limit_bytes"], 100 * MIB)
        self.assertEqual(data, json.loads(json.dumps(data, allow_nan=False)))

    def test_invalid_disk_values(self):
        for total, free in [(0, 0), (1, 2), (1, -1), (True, 0), (1, 0.5)]:
            with self.assertRaises(ValueError):
                DiskSpace(total=total, free=free)

    def test_small_export_needs_space_for_exporter_chunk(self):
        tiny = DiskSpace(total=4096 * MIB, free=512 * MIB + MIB // 2)
        result = estimate_resources(config(duration_s=1), DISK, export_disk=tiny)
        self.assertLess(result.conservative.export_bytes, MIB // 2)
        self.assertEqual(result.violations, ("export_disk",))

    def test_ipv6_and_ipv4_ip_literals_skip_lookup_cost(self):
        request = config(
            [{"id": "tcp", "targets": ["a", "b"]}],
            duration_s=21,
            targets=[
                {"id": "a", "host": "1.1.1.1", "families": [4]},
                {"id": "b", "host": "2606:4700:4700::1111", "families": [6]},
            ],
        )
        result = estimate_resources(request, DISK)
        self.assertEqual(result.conservative.traffic_bytes, 4 * 1024)

    def test_short_run_uses_first_attempt_and_no_daily_proration(self):
        self.assertTrue(estimate_resources(tcp(1, daily_traffic_bytes=3072), DISK).fits)
        self.assertFalse(
            estimate_resources(tcp(1, daily_traffic_bytes=3071), DISK).fits
        )

    def test_actual_cap_can_reject_export_alone(self):
        request = config([{"id": "demo", "interval_s": 1}], duration_s=500000)
        self.assertEqual(estimate_resources(request, DISK).violations, ("export_size",))

    def test_suppression_allowances_can_exceed_both_caps(self):
        request = config([{"id": "demo", "interval_s": 1}], duration_s=650000)
        self.assertEqual(
            estimate_resources(request, DISK).violations,
            ("recording_limit", "export_size"),
        )
