"""Configure the Broan ERV serial-to-MQTT bridge."""

import argparse
import re
import tomllib
from pathlib import Path
from urllib.parse import urlparse

import msgspec

from .protocol import MAX_SCALAR

# Active probes share the wall controller's bus. Space refresh cycles so a
# collision or repeated manual requests cannot turn into back-to-back probes.
PROBE_COOLDOWN_SECONDS = 60


class DeviceSettings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    id: str
    name: str
    manufacturer: str
    model: str

    @property
    def topic(self) -> str:
        return f"erv/{self.id}"

    @property
    def availability_topic(self) -> str:
        return f"{self.topic}/availability"

    @property
    def refresh_topic(self) -> str:
        return f"{self.topic}/refresh_airflow"

    @property
    def status_topic(self) -> str:
        return f"{self.topic}/probe_status"

    def reading_topic(self, key: str) -> str:
        return f"{self.topic}/{key}"

    def last_reported_topic(self, key: str) -> str:
        return f"{self.topic}/last_reported/{key}"

    def target_topic(self, key: str) -> str:
        return f"{self.topic}/set_target/{key}"

    @property
    def mode_topic(self) -> str:
        return f"{self.topic}/set_mode"

    @property
    def override_topic(self) -> str:
        return f"{self.topic}/override_until"

    def discovery_topic(self, component: str, key: str) -> str:
        return f"homeassistant/{component}/{self.id}/{key}/config"


class MqttSettings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    url: str
    username: str | None = None
    password: str | None = None


class SerialSettings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    port: str


class PollingSettings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    enabled: bool
    interval_seconds: int
    timed_override: bool = False


class TargetSettings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """The limits for every target. Home Assistant sets the target of each mode."""

    lowest_cfm: int
    highest_cfm: int


class Settings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    mqtt: MqttSettings
    device: DeviceSettings
    serial: SerialSettings
    polling: PollingSettings
    writable_targets: TargetSettings | None = None


class Broker(msgspec.Struct, frozen=True):
    host: str
    port: int
    tls: bool


class Options(argparse.Namespace):
    config: Path


def load_settings() -> tuple[Settings, Broker]:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="Bridge settings TOML file")
    args = parser.parse_args(namespace=Options())
    try:
        with args.config.open("rb") as file:
            settings = msgspec.convert(tomllib.load(file), type=Settings)
    except (OSError, UnicodeError, tomllib.TOMLDecodeError, msgspec.ValidationError) as error:
        parser.error(f"cannot load settings from {args.config}: {error}")
    poll_interval = settings.polling.interval_seconds
    probes_enabled = settings.polling.enabled
    if poll_interval != 0 and poll_interval < PROBE_COOLDOWN_SECONDS:
        parser.error("polling.interval_seconds must be 0 or at least 60")
    if poll_interval and not probes_enabled:
        parser.error("polling.interval_seconds requires polling.enabled")
    if settings.polling.timed_override and not probes_enabled:
        parser.error("polling.timed_override requires polling.enabled")
    limits = settings.writable_targets
    if limits is not None and not probes_enabled:
        parser.error("writable_targets requires polling.enabled")
    if limits is not None and not 0 < limits.lowest_cfm < limits.highest_cfm < MAX_SCALAR:
        parser.error(f"writable_targets needs 0 < lowest_cfm < highest_cfm < {MAX_SCALAR}")
    try:
        broker = urlparse(settings.mqtt.url)
        host = broker.hostname
        port = broker.port or (8883 if broker.scheme == "mqtts" else 1883)
    except ValueError:
        parser.error("cannot parse mqtt.url")
    if broker.scheme not in ("mqtt", "mqtts") or host is None:
        parser.error("mqtt.url must use mqtt:// or mqtts:// and include a host")
    username, password = settings.mqtt.username, settings.mqtt.password
    if password is not None and not bool(username):
        parser.error("mqtt.password requires mqtt.username")
    device = settings.device
    if re.fullmatch(r"[a-z0-9][a-z0-9_-]*", device.id) is None:
        parser.error("device id must contain lowercase letters, digits, underscores or hyphens")
    return settings, Broker(host, port, tls=broker.scheme == "mqtts")
