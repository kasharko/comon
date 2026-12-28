import json
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from comon.configuration import parse_configuration
from comon.interchange import decode_observation, encode_observation
from comon.planner import build_plan
from comon.probes import REGISTRY


def settings(probes, targets=(), duration=3600):
    return parse_configuration(
        json.dumps(
            {
                "schema_version": "1.0",
                "duration_s": duration,
                "targets": targets,
                "probes": probes,
            }
        )
    )


HOST = {"id": "web", "host": "example.com", "families": [4]}
TCP = {"id": "tcp", "targets": ["web"]}


class PlannerTests(unittest.TestCase):
    def test_worked_example_and_lookup_costs(self):
        second = {"id": "other", "host": "other.example", "families": [4]}
        config = settings([{**TCP, "targets": ["web", "other"]}], [HOST, second])
        with patch("socket.getaddrinfo", side_effect=AssertionError):
            plan = build_plan(config)
        self.assertEqual(plan.scheduled_measurements, 360)
        self.assertEqual(plan.scheduled_operations, 720)
        self.assertEqual(plan.operations_per_minute, 12)
        self.assertEqual(plan.expected_samples, 360)
        self.assertEqual(plan.config_hash, config.config_hash)
        self.assertEqual([o.probe_id for o in plan.operations], ["resolve", "tcp"] * 2)
        self.assertEqual(plan.operations[1].dependencies, ("resolve",))
        self.assertFalse(plan.operations[1].implemented)
        self.assertEqual(plan.operations[1].host, "other.example")
        reverse = settings([{**TCP, "targets": ["other", "web"]}], [second, HOST])
        self.assertEqual(plan, build_plan(reverse))
        self.assertEqual(plan.preview(), json.loads(json.dumps(plan.preview())))

    def test_both_families_round_up_and_charge_each_retry(self):
        plan = build_plan(
            settings([{**TCP, "max_attempts": 3}], [{**HOST, "families": [6, 4]}], 41)
        )
        self.assertEqual([o.family for o in plan.operations], [4, 4, 6, 6])
        self.assertEqual(plan.scheduled_measurements, 6)
        self.assertEqual(plan.max_measurement_attempts, 18)
        self.assertEqual(plan.scheduled_operations, 12)
        self.assertEqual(plan.max_attempts, 36)
        self.assertEqual(plan.max_retries, 24)
        self.assertEqual(plan.operations[0].max_attempts, 9)
        self.assertEqual(plan.operations[1].timeout_ms, 5000)

    def test_ip_needs_no_lookup(self):
        plan = build_plan(settings([TCP], [{**HOST, "host": "1.1.1.1"}], 20))
        self.assertEqual(plan.scheduled_operations, 1)
        self.assertEqual(plan.operations[0].dependencies, ())

    def test_offline_and_disabled(self):
        for probes in [[], [{"id": "demo", "enabled": False}]]:
            plan = build_plan(settings(probes))
            self.assertEqual(plan.operations, ())
            self.assertEqual(plan.max_attempts, 0)
            self.assertEqual(plan.operations_per_minute, 0)

    def test_retention_does_not_change_operation_count(self):
        for retain in [[], ["demo.total"], ["demo.total", "demo.connect"]]:
            plan = build_plan(settings([{"id": "demo", "retain": retain}], duration=60))
            self.assertEqual(plan.scheduled_operations, 12)
            self.assertEqual(plan.expected_samples, 12 * len(retain))
            self.assertIsNone(plan.operations[0].family)
            self.assertTrue(plan.operations[0].implemented)

    def test_shared_nested_prerequisite_counted_once(self):
        base = REGISTRY["demo"]
        with patch.dict(
            REGISTRY,
            {
                "middle": replace(base, id="middle", prerequisites=("demo",)),
                "outer": replace(base, id="outer", prerequisites=("middle", "demo")),
            },
        ):
            plan = build_plan(settings([{"id": "outer"}, {"id": "demo"}], duration=10))
            self.assertEqual(
                [o.probe_id for o in plan.operations], ["demo", "middle", "outer"]
            )
            self.assertEqual(plan.scheduled_operations, 6)
            self.assertEqual(plan.scheduled_measurements, 4)
            self.assertEqual(plan.expected_samples, 8)
            self.assertEqual(plan.operations[1].retain, ())

    def test_conflicting_shared_operations(self):
        spec = replace(REGISTRY["tcp"], id="other")
        with patch.dict(REGISTRY, {"other": spec}):
            for change in [{"interval_s": 30}, {"max_attempts": 2}]:
                with (
                    self.subTest(change=change),
                    self.assertRaisesRegex(ValueError, "resolve"),
                ):
                    build_plan(
                        settings([TCP, {**TCP, "id": "other", **change}], [HOST])
                    )

    def test_shared_remote_dependency(self):
        with patch.dict(REGISTRY, {"other": replace(REGISTRY["tcp"], id="other")}):
            plan = build_plan(settings([TCP, {**TCP, "id": "other"}], [HOST], 20))
            self.assertEqual(plan.scheduled_operations, 3)
            self.assertEqual([o.probe_id for o in plan.operations].count("resolve"), 1)

    def test_cycles_and_unknown_dependencies(self):
        base = REGISTRY["demo"]
        for name in ["missing", "other"]:
            with (
                patch.dict(
                    REGISTRY,
                    {
                        "demo": replace(base, prerequisites=(name,)),
                        "other": replace(base, id="other", prerequisites=("demo",)),
                    },
                ),
                self.assertRaises(ValueError),
            ):
                build_plan(settings([{"id": "demo"}]))

    def test_new_definition_does_not_break_historical_observations(self):
        text = (Path(__file__).parent / "fixtures" / "observation-v1.json").read_text(
            encoding="utf-8"
        )
        old = decode_observation(text)
        with patch.dict(
            REGISTRY, {"demo": replace(REGISTRY["demo"], version="2", metrics=())}
        ):
            self.assertEqual(
                build_plan(settings([{"id": "demo"}])).operations[0].probe_version, "2"
            )
            self.assertEqual(decode_observation(encode_observation(old)), old)
            with self.assertRaises(ValueError):
                encode_observation(replace(old, probe_version="999"))

    def test_preview_includes_retry_limits_for_each_operation(self):
        plan = build_plan(settings([{**TCP, "max_attempts": 2}], [HOST], 60))
        preview = plan.preview()
        self.assertEqual(preview["max_attempts_per_minute"], 12)
        for row in preview["operations"]:
            self.assertEqual(row["max_attempts"], 6)

    def test_explicit_prerequisite_retains_requested_metrics_once(self):
        with patch.dict(
            REGISTRY,
            {
                "another": replace(
                    REGISTRY["demo"], id="another", prerequisites=("demo",)
                )
            },
        ):
            plan = build_plan(
                settings(
                    [
                        {"id": "another", "retain": []},
                        {"id": "demo", "retain": ["demo.total"]},
                    ],
                    duration=5,
                )
            )
            self.assertEqual(plan.scheduled_operations, 2)
            self.assertEqual(plan.operations[0].retain, ("demo.total",))
            self.assertEqual(plan.expected_samples, 1)
