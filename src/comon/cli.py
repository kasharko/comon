import argparse
import asyncio
import json
from importlib.resources import files

from .probes import REGISTRY, FakeClock, SyntheticProbe
from .service import run_demo


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="comon", description="CoMon offline network diagnostics demo"
    )
    commands = parser.add_subparsers(required=True)
    commands.add_parser("demo", help="Run one synthetic operation offline")
    parser.parse_args()

    observation = asyncio.run(run_demo(SyntheticProbe(FakeClock())))
    spec = REGISTRY[observation.probe_id]
    catalog = files("comon").joinpath("en.json")
    labels = json.loads(catalog.read_text(encoding="utf-8"))
    print(labels[spec.label_key])
    values = observation.values
    for metric in spec.metrics:
        print(f"{labels[metric.label_key]} = {values[metric.id]} {metric.unit}")
