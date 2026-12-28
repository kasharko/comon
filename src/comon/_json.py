"""Shared JSON checks and deterministic configuration encoding."""

import hashlib
import json


def _check_json(value: object) -> None:
    # json.dumps otherwise silently converts integer keys to strings.
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("Configuration keys must be strings")
            _check_json(item)
    elif isinstance(value, list):
        for item in value:
            _check_json(item)
    elif value is not None and not isinstance(value, (str, bool, int, float)):
        raise TypeError("Expected a JSON configuration value")


def configuration_json(config: dict[str, object]) -> str:
    """Produce compact, sorted UTF-8 JSON while retaining array order."""
    _check_json(config)
    data = json.dumps(
        config,
        sort_keys=True,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return data


def configuration_hash(config: dict[str, object]) -> str:
    return hashlib.sha256(configuration_json(config).encode("utf-8")).hexdigest()


def unique_object(items: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("Duplicate JSON field")
    return result
