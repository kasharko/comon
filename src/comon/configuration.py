"""Parse recording settings without resolving destinations or starting probes."""

import json
import re
from ipaddress import IPv6Address, ip_address
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ._json import configuration_hash, unique_object
from .probes import REGISTRY

_MAX_SECONDS = 31 * 86400
_Id = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,62}$")]


class _Frozen(BaseModel):
    model_config = ConfigDict(
        frozen=True, strict=True, extra="forbid", hide_input_in_errors=True
    )

    # JSON arrays become immutable tuples before strict item validation.
    @field_validator("*", mode="before")
    @classmethod
    def _tuple(cls, value: object) -> object:
        return tuple(value) if isinstance(value, list) else value


def _unique(values: tuple[str, ...]) -> tuple[str, ...]:
    if len(set(values)) != len(values):
        raise ValueError("Duplicate identifier")
    return tuple(sorted(values))


class Target(_Frozen):
    id: _Id
    host: str
    families: tuple[int, ...] = (4, 6)

    @field_validator("families")
    @classmethod
    def _families(cls, values: tuple[int, ...]) -> tuple[int, ...]:
        if not values or len(set(values)) != len(values) or not set(values) <= {4, 6}:
            raise ValueError("Choose IPv4, IPv6 or both, once each")
        return tuple(sorted(values))

    @field_validator("host")
    @classmethod
    def _host(cls, host: str) -> str:
        if not host.isascii() or "%" in host:
            raise ValueError("Expected an ASCII hostname or public IP")
        try:
            address = ip_address(host)
        except ValueError:
            name = host.removesuffix(".").lower()
            labels = name.split(".")
            if (
                len(name) > 253
                or len(labels) < 2
                or labels[-1]
                in {"localhost", "local", "internal", "home", "lan", "onion"}
                or name.endswith(".home.arpa")
                or not labels[-1].isalpha()
                or any(
                    not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                    for label in labels
                )
            ):
                raise ValueError("Expected a public hostname") from None
            return name
        if (
            not address.is_global
            or address.is_multicast
            or address.is_reserved
            or (isinstance(address, IPv6Address) and address.ipv4_mapped)
        ):
            raise ValueError("Expected a public unicast address")
        return str(address)

    @model_validator(mode="after")
    def _family_matches(self) -> "Target":
        try:
            address = ip_address(self.host)
        except ValueError:
            return self
        if self.families != (address.version,):
            raise ValueError("Choose only the family of the supplied address")
        return self


class ProbeSettings(_Frozen):
    id: _Id
    enabled: bool = True
    targets: tuple[_Id, ...] = ()
    interval_s: int = Field(gt=0, le=_MAX_SECONDS)
    timeout_ms: int = Field(gt=0)
    max_attempts: int = Field(default=1, ge=1, le=3)
    retain: tuple[str, ...]

    @model_validator(mode="before")
    @classmethod
    def _defaults(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        key = data.get("id")
        if not isinstance(key, str) or key not in REGISTRY:
            raise ValueError("Unknown probe")
        spec = REGISTRY[key]
        return {
            "interval_s": spec.default_interval_s,
            "timeout_ms": spec.timeout_ms,
            "retain": [m.id for m in spec.metrics],
            **data,
        }

    @field_validator("targets", "retain")
    @classmethod
    def _canonical(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        return _unique(values)

    @model_validator(mode="after")
    def _limits(self) -> "ProbeSettings":
        spec = REGISTRY[self.id]
        if (
            self.interval_s < spec.minimum_interval_s
            or self.timeout_ms > spec.timeout_ms
        ):
            raise ValueError("Interval or deadline outside probe limits")
        if set(self.retain) - {m.id for m in spec.metrics}:
            raise ValueError("Unknown metric for this probe")
        if bool(self.targets) != spec.requires_target:
            raise ValueError("Probe target selection is inconsistent")
        return self


class RecordingConfig(_Frozen):
    schema_version: Literal["1.0"]
    duration_s: int = Field(default=3600, gt=0, le=_MAX_SECONDS)
    recording_limit_bytes: int = Field(default=1024**3, gt=0, le=1024**3)
    daily_traffic_bytes: int = Field(default=100 * 1024**2, gt=0, le=2**63 - 1)
    targets: tuple[Target, ...] = Field(default=(), max_length=8)
    probes: tuple[ProbeSettings, ...]

    @model_validator(mode="after")
    def _references(self) -> "RecordingConfig":
        ids = _unique(tuple(t.id for t in self.targets))
        _unique(tuple(t.host for t in self.targets))
        _unique(tuple(p.id for p in self.probes))
        if {key for p in self.probes for key in p.targets} != set(ids):
            raise ValueError("Every target must be declared and referenced")
        return self

    def snapshot(self) -> dict[str, object]:
        """Freeze only settings affecting measurement, in a stable order."""
        return self.model_dump(mode="json")

    @property
    def config_hash(self) -> str:
        return configuration_hash(self.snapshot())


class ExecutionMetadata(_Frozen):
    """Effective scheduling policy, independent of the configuration hash."""

    model_config = ConfigDict(revalidate_instances="always")
    schema_version: Literal["1.0"]
    control_targets: tuple[_Id, ...] = Field(max_length=8)

    @field_validator("control_targets")
    @classmethod
    def _controls(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        return _unique(values)


class ChartPreferences(_Frozen):
    visible: tuple[str, ...] = ()

    @field_validator("visible")
    @classmethod
    def _charts(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        if set(values) - {m.id for p in REGISTRY.values() for m in p.metrics}:
            raise ValueError("Unknown chart metric")
        return _unique(values)


def parse_configuration(text: str) -> RecordingConfig:
    """Return a normalized, immutable recording configuration."""
    if len(text) > 65536 or len(text.encode()) > 65536:
        raise ValueError("Configuration exceeds 64 KiB")
    try:
        data = json.loads(text, object_pairs_hook=unique_object)
    except RecursionError:
        raise ValueError("Excessive JSON nesting") from None
    draft = RecordingConfig.model_validate(data)
    probes = tuple(sorted((p for p in draft.probes if p.enabled), key=lambda p: p.id))
    used = {key for p in probes for key in p.targets}
    targets = tuple(
        sorted((t for t in draft.targets if t.id in used), key=lambda t: t.id)
    )
    return draft.model_copy(update={"targets": targets, "probes": probes})
