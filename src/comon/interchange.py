"""Portable, bounded JSON records for individual observations."""

import json
import re
from dataclasses import fields

from pydantic import TypeAdapter

from ._json import unique_object
from .observations import (
    SCHEMA_VERSION,
    SELECTIVE_SCHEMA_VERSION,
    Connection,
    Observation,
    SessionMetadata,
)
from .probes import REGISTRY

MAX_RECORD_BYTES = 64 * 1024
_ADAPTER: TypeAdapter[Observation] = TypeAdapter(Observation)


def _check_version(data: object) -> None:
    match data:
        case {"session": {"schema_version": str(version)}} if re.fullmatch(
            r"[0-9]{1,6}\.[0-9]{1,6}", version
        ):
            pass
        case _:
            raise ValueError("Missing or invalid observation schema version")
    if version not in (SCHEMA_VERSION, SELECTIVE_SCHEMA_VERSION):
        raise ValueError(
            f"Unsupported observation schema {version}. Upgrade CoMon or export schema {SCHEMA_VERSION}."
        )


def _validate_metadata(metadata: SessionMetadata) -> None:
    if metadata.device_id.version != 4 or metadata.session_id.version != 4:
        raise ValueError("Expected random device and session UUIDs")
    if not re.fullmatch("[0-9a-f]{64}", metadata.config_hash):
        raise ValueError("Invalid configuration hash")
    if (
        not metadata.app_version
        or not metadata.os_version
        or metadata.preset_version == ""
    ):
        raise ValueError("Missing version metadata")


def _validate(record: Observation) -> None:
    _validate_metadata(record.session)
    prior = record.retry_of_sequence
    if not 1 <= record.attempt <= record.sequence or (record.attempt == 1) != (
        prior is None
    ):
        raise ValueError("Invalid attempt numbering")
    if prior is not None and (
        not record.attempted or not record.attempt - 1 <= prior < record.sequence
    ):
        raise ValueError("Invalid retry reference")
    spec = REGISTRY.get(record.probe_id)
    if spec is None or spec.version != record.probe_version:
        raise ValueError("Unknown probe or version")
    definitions = spec.metrics
    if record.session.schema_version == SELECTIVE_SCHEMA_VERSION:
        retained = {m.id for m in record.metrics}
        definitions = tuple(m for m in definitions if m.id in retained)
    for metric, definition in zip(record.metrics, definitions, strict=True):
        if (metric.id, metric.unit) != (definition.id, definition.unit):
            raise ValueError("Unexpected metric ID or unit")
        if (
            metric.value is not None
            and not definition.minimum <= metric.value <= definition.maximum
        ):
            raise ValueError("Metric outside registered range")


def decode_observation(text: str) -> Observation:
    """Read one UTF-8 JSON object without initializing a session or running probes."""
    if len(text) > MAX_RECORD_BYTES or len(text.encode("utf-8")) > MAX_RECORD_BYTES:
        raise ValueError("Observation exceeds 64 KiB")
    try:
        # Check duplicates and dispatch versions before interpreting the payload.
        data = json.loads(text, object_pairs_hook=unique_object)
    except RecursionError:
        raise ValueError("Excessive JSON nesting") from None
    _check_version(data)
    try:
        # Defaulted constructor fields must still be explicit on the wire.
        for key, model in (("session", SessionMetadata), ("connection", Connection)):
            if set(data[key]) != {f.name for f in fields(model)}:
                raise ValueError("Incomplete record")
        # JSON strict mode still accepts 6.0 for Literal[6] and truncates
        # fractional seconds beyond Python datetime precision.
        family = data["connection"]["family"]
        if family is not None and type(family) is not int:
            raise ValueError("Invalid address family")
        for field in ("scheduled_utc", "start_utc", "finish_utc"):
            stamp = data["timing"][field]
            if stamp is not None and not re.fullmatch(
                r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z",
                stamp,
            ):
                raise ValueError("Expected a UTC timestamp")
        record = _ADAPTER.validate_json(text, strict=True, extra="forbid")
        if len(record.timing.flags) != len(data["timing"]["flags"]):
            raise ValueError("Duplicate flag")
        _validate(record)
    except (ValueError, TypeError, KeyError):
        raise ValueError(
            f"Invalid observation for schema {data['session']['schema_version']}"
        ) from None
    return record


def encode_observation(record: Observation) -> str:
    """Produce deterministic, single-line JSON suitable for UTF-8 transport."""
    _validate(record)
    data = _ADAPTER.dump_python(record, mode="json", warnings="error")
    data["timing"]["flags"].sort()
    text = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    decode_observation(text)
    return text
