"""Publish observed Broan replies to Home Assistant over MQTT."""

import argparse
import fcntl
import json
import math
import os
import queue
import re
import select
import struct
import sys
import termios
import threading
import time
import tomllib
import tty
from collections.abc import Iterable, Iterator
from contextlib import nullcontext, suppress
from datetime import UTC, datetime
from enum import Enum, IntEnum, StrEnum, auto
from pathlib import Path
from urllib.parse import urlparse

import msgspec
import paho.mqtt.client as mqtt

type Reading = str | int | float


class RegisterField(msgspec.Struct, frozen=True):
    name: str
    key: str
    unit: str | None
    expiry: int | None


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


class Address(IntEnum):
    ERV = 0x10
    TOUCHSCREEN = 0x12
    PROBE = 0x13


class Command(IntEnum):
    RELEASE = 0x04
    TAKE = 0x05
    READ = 0x20
    REPLY = 0x21
    WRITE = 0x40
    WRITE_ACK = 0x41


class RefreshStatus(StrEnum):
    READY = "Ready"
    COOLDOWN = "Probe cooldown"
    REFRESHED = "Refreshed"


class FrameMarker(IntEnum):
    SYNC = 0x01
    END = 0x04


class FrameIndex(IntEnum):
    TARGET = 1
    SENDER = 2
    MARKER = 3
    PAYLOAD_LENGTH = 4


BYTE_MASK = 0xFF
MIN_SCALAR = -100
MAX_SCALAR = 1000
MAX_HUMIDITY_PERCENT = 100
HEADER_SIZE = 5
TRAILER_SIZE = 2
FRAME_OVERHEAD = HEADER_SIZE + TRAILER_SIZE
REGISTER_HEADER_SIZE = 3
SCALAR_SIZE = 4
SECONDS_PER_DAY = 86400
NO_WARNING = 0xFFFFFFFF
RX_BUFFER_SIZE = 4096
SERIAL_IDLE_TIMEOUT = 30
SERIAL_WAIT = 0.1
AVAILABILITY_INTERVAL = 10
TELEMETRY_INTERVAL = 10
TARGET_INTERVAL = 60
HANDOFF_MIN_AGE = 0.005
HANDOFF_MAX_AGE = 0.008
# A target write takes 5.7 ms on the wire. The ERV ends the handoff after 13 to 17 ms.
WRITE_HANDOFF_MAX_AGE = 0.006
# After a longer stall, the bridge does not know when the bytes in the serial buffer arrived.
MAX_STALL = 0.001
MODE_MAX_AGE = 3
REFRESH_TIMEOUT = 10
REPLY_TIMEOUT = 0.5
RECOVERY_TIMEOUT = 3
RECOVERY_EXCHANGES = 3
PASSIVE_SAMPLE_MAX_AGE = 2
TARGET_READ_INTERVAL = 600
TARGET_REREAD_DELAY = 30
BASE_MODE_EXPIRY = 60


class Register(StrEnum):
    SUPPLY_AIRFLOW = "0510"
    EXHAUST_AIRFLOW = "0610"
    SUPPLY_FAN_SPEED = "0310"
    EXHAUST_FAN_SPEED = "0410"
    POWER = "2350"
    BASE_MODE = "0220"
    ACTIVE_MODE = "0720"
    COUNTDOWN = "0330"
    TOUCHSCREEN_HUMIDITY = "0450"
    FILTER_LIFE = "0830"
    UPTIME = "1400"
    WARNING = "1a00"
    INTAKE_TEMPERATURE = "01e0"
    MED_SUPPLY_TARGET = "0622"
    MED_EXHAUST_TARGET = "0822"
    MIN_SUPPLY_TARGET = "0a50"
    MIN_EXHAUST_TARGET = "0b50"
    MAX_SUPPLY_TARGET = "0e50"
    MAX_EXHAUST_TARGET = "0f50"
    TOUCHSCREEN_TEMPERATURE = "0550"


type Measurements = dict[Register, Reading]
type AirflowTargetsCfm = dict[Register, int]


FAN_SPEED = (Register.SUPPLY_FAN_SPEED, Register.EXHAUST_FAN_SPEED)
# Active probes share the wall controller's bus. Space refresh cycles so a
# collision or repeated manual requests cannot turn into back-to-back probes.
PROBE_COOLDOWN_SECONDS = 60
POLL_EXPIRY_GRACE_SECONDS = 60


class ActiveMode(StrEnum):
    IDLE = "Idle"
    MIN = "MIN"
    MAX = "MAX"
    TURBO = "Turbo"
    MED = "MED"
    OVERRIDE = "Override"


class RequestedMode(IntEnum):
    OVERRIDE = 2
    MIN = 9
    MAX = 10
    MED = 11

    def field(self) -> bytes:
        value = bytes([self])
        return bytes.fromhex(REQUESTED_MODE) + bytes([len(value)]) + value


MODE_CODES = {mode.name: mode for mode in (RequestedMode.MIN, RequestedMode.MED, RequestedMode.MAX)}
RUNNING_MODES = frozenset((*MODE_CODES, ActiveMode.OVERRIDE))
MODE = {
    0: ActiveMode.IDLE,
    1: ActiveMode.MIN,
    2: ActiveMode.MAX,
    3: ActiveMode.TURBO,
    4: ActiveMode.MED,
    5: ActiveMode.OVERRIDE,
}
BASE_MODE = {1: "Standby", **{code: name for name, code in MODE_CODES.items()}}
# The touchscreen mode is written here. The ERV reports the result as the base mode.
REQUESTED_MODE = "0020"
MODE_OPTIONS = {Register.BASE_MODE: BASE_MODE, Register.ACTIVE_MODE: MODE}
FIELDS: dict[Register, RegisterField] = {
    Register.INTAKE_TEMPERATURE: RegisterField("Intake temperature", "intake_temperature", "°C", 60),
    Register.SUPPLY_AIRFLOW: RegisterField("Supply airflow", "supply_airflow", "CFM", 60),
    Register.EXHAUST_AIRFLOW: RegisterField("Exhaust airflow", "exhaust_airflow", "CFM", 60),
    Register.SUPPLY_FAN_SPEED: RegisterField("Supply fan speed", "supply_fan_speed", "rpm", 60),
    Register.EXHAUST_FAN_SPEED: RegisterField("Exhaust fan speed", "exhaust_fan_speed", "rpm", 60),
    Register.POWER: RegisterField("Power draw", "power_draw", "W", 60),
    Register.MED_SUPPLY_TARGET: RegisterField("MED supply target", "med_supply_target", "CFM", None),
    Register.MED_EXHAUST_TARGET: RegisterField("MED exhaust target", "med_exhaust_target", "CFM", None),
    Register.MIN_SUPPLY_TARGET: RegisterField("MIN supply target", "min_supply_target", "CFM", None),
    Register.MIN_EXHAUST_TARGET: RegisterField("MIN exhaust target", "min_exhaust_target", "CFM", None),
    Register.MAX_SUPPLY_TARGET: RegisterField("MAX supply target", "max_supply_target", "CFM", None),
    Register.MAX_EXHAUST_TARGET: RegisterField("MAX exhaust target", "max_exhaust_target", "CFM", None),
    Register.BASE_MODE: RegisterField("Base mode", "base_mode", None, BASE_MODE_EXPIRY),
    Register.COUNTDOWN: RegisterField("Override timer", "override_timer", "s", 20),
    Register.ACTIVE_MODE: RegisterField("Active mode", "active_mode", None, 60),
    Register.TOUCHSCREEN_HUMIDITY: RegisterField("Touchscreen humidity", "touchscreen_humidity", "%", 90),
    Register.TOUCHSCREEN_TEMPERATURE: RegisterField("Touchscreen temperature", "touchscreen_temperature", "°C", 90),
    Register.FILTER_LIFE: RegisterField("Filter reminder countdown", "filter_countdown", "d", 90),
    Register.UPTIME: RegisterField("Uptime", "uptime", "s", 90),
    Register.WARNING: RegisterField("Warning code", "warning_code", None, 60),
}
# Home Assistant sends this when someone presses the refresh button.
REFRESH_PAYLOAD = "PRESS"
PROBE_ORDER = (Register.SUPPLY_AIRFLOW, Register.EXHAUST_AIRFLOW, *FAN_SPEED, Register.POWER)
# The touchscreen writes supply and exhaust together, in this order.
MED_TARGETS = (Register.MED_SUPPLY_TARGET, Register.MED_EXHAUST_TARGET)
MAX_TARGETS = (Register.MAX_SUPPLY_TARGET, Register.MAX_EXHAUST_TARGET)
TARGET_PAIRS = (
    (Register.MIN_SUPPLY_TARGET, Register.MIN_EXHAUST_TARGET),
    MED_TARGETS,
    MAX_TARGETS,
)
TARGETS = tuple(register for pair in TARGET_PAIRS for register in pair)
TARGET_BY_KEY = {FIELDS[register].key: register for register in TARGETS}
TARGET_ATTRIBUTES = (
    "{{ {'last_reported_at': value_json.last_reported_at, 'timestamp_source': value_json.timestamp_source} | tojson }}"
)
TOUCHSCREEN_READINGS = {Register.TOUCHSCREEN_HUMIDITY, Register.TOUCHSCREEN_TEMPERATURE}


def publish_target(client: mqtt.Client, device: DeviceSettings, key: str, value: Reading) -> mqtt.MQTTMessageInfo:
    payload = json.dumps(
        {
            "value": value,
            "last_reported_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "timestamp_source": "Serial observation",
        }
    )
    return client.publish(device.last_reported_topic(key), payload, qos=1, retain=True)


def publish_discovery(
    client: mqtt.Client,
    device: DeviceSettings,
    reason: mqtt.ReasonCode,
    poll_interval: int,
    probes_enabled: bool,
    limits: TargetSettings | None,
) -> None:
    if reason.is_failure:
        print(f"MQTT connection refused: {reason}", file=sys.stderr, flush=True)
        return
    client.publish(device.availability_topic, "offline", qos=1, retain=True)
    device_info = {
        "identifiers": [device.id],
        "name": device.name,
        "manufacturer": device.manufacturer,
        "model": device.model,
    }
    for register, field in FIELDS.items():
        name, key, unit, expiry = field.name, field.key, field.unit, field.expiry
        config: dict[str, object] = {
            "name": name,
            "unique_id": f"{device.id}_{key}",
            "device": device_info,
        }
        if expiry is None:
            topic = device.last_reported_topic(key)
            config.update(
                state_topic=topic,
                value_template="{{ value_json.value }}",
                json_attributes_topic=topic,
                json_attributes_template=TARGET_ATTRIBUTES,
            )
            # A target has a control or a sensor, not both. They show the same reported value.
            unused = "number" if limits is None else "sensor"
            client.publish(device.discovery_topic(unused, key), b"", qos=1, retain=True)
            if limits is not None:
                config.update(
                    unique_id=f"{device.id}_{key}_control",
                    availability_topic=device.availability_topic,
                    command_topic=device.target_topic(key),
                    retain=False,
                    qos=0,
                    min=limits.lowest_cfm,
                    max=limits.highest_cfm,
                    step=1,
                    mode="box",
                    device_class="volume_flow_rate",
                    unit_of_measurement="ft³/min",
                    entity_category="config",
                )
                client.publish(device.discovery_topic("number", key), json.dumps(config), qos=1, retain=True)
                continue
        else:
            if poll_interval and register in PROBE_ORDER:
                expiry = poll_interval + POLL_EXPIRY_GRACE_SECONDS
            config.update(
                state_topic=device.reading_topic(key), availability_topic=device.availability_topic, expire_after=expiry
            )
        if unit is not None:
            config.update(unit_of_measurement=unit, state_class="measurement")
        if unit == "°C":
            config.update(device_class="temperature", suggested_display_precision=1)
        elif unit == "%":
            config.update(device_class="humidity", suggested_display_precision=1)
        elif unit == "rpm":
            config.update(suggested_display_precision=0, icon="mdi:fan")
        elif unit == "W":
            config.update(device_class="power", suggested_display_precision=1)
        elif unit in ("d", "s"):
            config.update(device_class="duration", entity_category="diagnostic", suggested_display_precision=0)
        elif unit == "CFM":
            config.update(
                device_class="volume_flow_rate",
                unit_of_measurement="ft³/min",
                suggested_display_precision=0,
                icon="mdi:weather-windy",
            )
            if expiry is None:
                config["entity_category"] = "diagnostic"
        elif register in MODE_OPTIONS:
            config.update(
                device_class="enum",
                options=[*MODE_OPTIONS[register].values(), "Unknown"],
                icon="mdi:fan",
            )
        elif register is Register.WARNING:
            config.update(entity_category="diagnostic", icon="mdi:alert-outline")
        client.publish(device.discovery_topic("sensor", key), json.dumps(config), qos=1, retain=True)
    if limits is not None:
        client.subscribe([(device.target_topic(key), 0) for key in TARGET_BY_KEY] + [(device.mode_topic, 0)])
    common = {"device": device_info, "availability_topic": device.availability_topic}
    mode = {
        **common,
        "name": "Mode",
        "unique_id": f"{device.id}_mode_control",
        "state_topic": device.reading_topic(FIELDS[Register.BASE_MODE].key),
        # Home Assistant shows "None" as unknown, for example in standby.
        "value_template": f"{{{{ value if value in {list(MODE_CODES)} else 'None' }}}}",
        "command_topic": device.mode_topic,
        "options": list(MODE_CODES),
        "icon": "mdi:fan",
    }
    mode_config = b"" if limits is None else json.dumps(mode)
    client.publish(device.discovery_topic("select", "mode"), mode_config, qos=1, retain=True)
    button_config_topic = device.discovery_topic("button", "refresh_airflow")
    status_config_topic = device.discovery_topic("sensor", "probe_status")
    if not probes_enabled:
        client.publish(button_config_topic, b"", qos=1, retain=True)
        client.publish(status_config_topic, b"", qos=1, retain=True)
        return
    button = {
        **common,
        "name": "Refresh airflow and RPM",
        "unique_id": f"{device.id}_refresh_airflow",
        "icon": "mdi:refresh",
        "command_topic": device.refresh_topic,
        "payload_press": REFRESH_PAYLOAD,
        "retain": False,
        "qos": 0,
    }
    status = {
        **common,
        "name": "Serial refresh status",
        "unique_id": f"{device.id}_probe_status",
        "state_topic": device.status_topic,
        "entity_category": "diagnostic",
    }
    client.publish(button_config_topic, json.dumps(button), qos=1, retain=True)
    client.publish(status_config_topic, json.dumps(status), qos=1, retain=True)
    client.subscribe(device.refresh_topic, qos=0)


def extract_frames(buffer: bytearray) -> Iterator[bytes]:
    while len(buffer) >= FRAME_OVERHEAD:
        if buffer[0] != FrameMarker.SYNC or buffer[FrameIndex.MARKER] != FrameMarker.SYNC:
            del buffer[0]
            continue
        end = buffer[FrameIndex.PAYLOAD_LENGTH] + FRAME_OVERHEAD
        if len(buffer) < end:
            return
        frame = bytes(buffer[:end])
        if frame[-1] != FrameMarker.END or ((1 - sum(frame[:-TRAILER_SIZE])) & BYTE_MASK) != frame[-TRAILER_SIZE]:
            del buffer[0]
            continue
        del buffer[:end]
        yield frame


class DecodedFrame(msgspec.Struct):
    readings: Measurements = {}
    remaining_seconds: int | None = None


def decode_readings(frame: bytes) -> DecodedFrame:
    touchscreen_write = (
        frame[FrameIndex.TARGET] == Address.ERV
        and frame[FrameIndex.SENDER] == Address.TOUCHSCREEN
        and frame[HEADER_SIZE] == Command.WRITE
    )
    erv_reply = frame[FrameIndex.SENDER] == Address.ERV and frame[HEADER_SIZE] == Command.REPLY
    if not (touchscreen_write or erv_reply):
        return DecodedFrame()
    cursor = HEADER_SIZE + 1
    decoded = DecodedFrame()
    while cursor + REGISTER_HEADER_SIZE <= len(frame) - TRAILER_SIZE:
        register_code = frame[cursor : cursor + 2].hex()
        length = frame[cursor + 2]
        end = cursor + REGISTER_HEADER_SIZE + length
        if end > len(frame) - TRAILER_SIZE:
            return DecodedFrame()
        raw = frame[cursor + REGISTER_HEADER_SIZE : end]
        cursor = end
        try:
            register = Register(register_code)
        except ValueError:
            continue
        if (register in TOUCHSCREEN_READINGS) != touchscreen_write:
            continue
        if register in (Register.BASE_MODE, Register.ACTIVE_MODE) and length in (1, SCALAR_SIZE):
            code = int.from_bytes(raw, "little")
            value = MODE_OPTIONS[register].get(code, "Unknown")
        elif register == Register.COUNTDOWN and length == SCALAR_SIZE:
            decoded.remaining_seconds = int.from_bytes(raw, "little")
            value = decoded.remaining_seconds
        elif register in (Register.FILTER_LIFE, Register.UPTIME, Register.WARNING) and length == SCALAR_SIZE:
            count = int.from_bytes(raw, "little")
            if register == Register.FILTER_LIFE:
                value = round(count / SECONDS_PER_DAY, 2)
            elif register == Register.UPTIME:
                value = count
            else:
                value = "OK" if count == NO_WARNING else f"W{count}"
        elif FIELDS[register].unit is not None and length == SCALAR_SIZE:
            (decoded_float,) = struct.unpack("<f", raw)
            if register in FAN_SPEED or register == Register.POWER:
                if not math.isfinite(decoded_float) or decoded_float < 0:
                    continue
            elif not (MIN_SCALAR < decoded_float < MAX_SCALAR):
                continue
            if register == Register.TOUCHSCREEN_HUMIDITY and not 0 <= decoded_float <= MAX_HUMIDITY_PERCENT:
                continue
            value = round(decoded_float, 2)
        else:
            continue
        decoded.readings[register] = value
    return decoded if cursor == len(frame) - TRAILER_SIZE else DecodedFrame()


class TargetPlan(msgspec.Struct, frozen=True):
    writes: list[bytes]
    # The ERV must report these values for all six targets after the writes.
    expected: Measurements


def check_target_limits(limits: TargetSettings, register: Register, cfm: float) -> None:
    if not limits.lowest_cfm <= cfm <= limits.highest_cfm:
        raise ValueError(f"{FIELDS[register].name} {cfm} is outside {limits.lowest_cfm}-{limits.highest_cfm} CFM")


def plan_target_change(limits: TargetSettings, current: Measurements, changes_cfm: AirflowTargetsCfm) -> TargetPlan:
    """Plan the writes for one changed level."""
    desired = {register: float(value) for register, value in (current | changes_cfm).items()}
    for side in zip(*TARGET_PAIRS, strict=True):
        low, medium, high = (desired[register] for register in side)
        if not low <= medium <= high:
            raise ValueError("keep MIN <= MED <= MAX")
    pairs = [pair for pair in TARGET_PAIRS if any(desired[register] != current[register] for register in pair)]
    # On the B160E75RS, a MAX write resets MED to 40% of the way from MIN to MAX.
    # It does not change MIN or the other MAX side. A MIN write changes no other target.
    if pairs == [MAX_TARGETS]:
        pairs.append(MED_TARGETS)
    writes: list[bytes] = []
    for pair in pairs:
        payload = bytes((Command.WRITE,))
        for register in pair:
            check_target_limits(limits, register, desired[register])
            payload += bytes.fromhex(register) + bytes((SCALAR_SIZE,)) + struct.pack("<f", desired[register])
        writes.append(payload)
    return TargetPlan(writes, {**desired})


class OverrideAction(Enum):
    OFF = auto()
    RELEASE = auto()


class OverrideDeadline(msgspec.Struct, frozen=True):
    until: float


type OverrideCommand = OverrideDeadline | OverrideAction


def parse_override(payload: bytes, now: float, epoch: float) -> OverrideCommand:
    if payload == b"release":
        return OverrideAction.RELEASE
    if payload == b"off":
        return OverrideAction.OFF
    if re.fullmatch(rb"[0-9]{10}", payload) and 0 < (seconds := int(payload) - epoch) <= SECONDS_PER_DAY:
        return OverrideDeadline(now + seconds)
    raise ValueError("Expected a future Unix timestamp within one day, off or release")


class PendingSettings:
    """Keep the first request's place when a newer value arrives for the same setting."""

    def __init__(self) -> None:
        self.mode: RequestedMode | None = None
        self.targets_cfm: AirflowTargetsCfm = {}
        self.order: list[Register] = []

    def queue(self, device: DeviceSettings, limits: TargetSettings, topic: str, payload: bytes) -> None:
        if topic == device.mode_topic:
            mode = payload.decode()
            if mode not in MODE_CODES:
                raise ValueError(f"unknown mode {mode}")
            self.mode = MODE_CODES[mode]
            register = Register.BASE_MODE
        else:
            register = next((reg for key, reg in TARGET_BY_KEY.items() if device.target_topic(key) == topic), None)
            if register is None:
                raise ValueError(f"unknown target {topic}")
            cfm = int(payload)
            check_target_limits(limits, register, cfm)
            self.targets_cfm[register] = cfm
        if register not in self.order:
            self.order.append(register)

    def pop_mode(self) -> RequestedMode | None:
        mode = self.mode
        if mode is not None:
            self.order.remove(Register.BASE_MODE)
            self.mode = None
        return mode

    def pop_airflow_pair(self) -> AirflowTargetsCfm:
        pair = next(pair for pair in TARGET_PAIRS if self.order[0] in pair)
        changes = {reg: self.targets_cfm.pop(reg) for reg in pair if reg in self.targets_cfm}
        for register in changes:
            self.order.remove(register)
        return changes


class MqttSession:
    def __init__(self) -> None:
        self.pending: OverrideCommand | None = None
        self.released = False
        self.settings = PendingSettings()


class MqttConnection:
    def __init__(self) -> None:
        self.session: MqttSession | None = None
        self.lock = threading.Lock()

    def connect(self) -> None:
        with self.lock:
            self.session = MqttSession()

    def disconnect(self) -> None:
        with self.lock:
            self.session = None

    def receive_setting(self, device: DeviceSettings, limits: TargetSettings, topic: str, payload: bytes) -> None:
        with self.lock:
            if self.session is not None:
                self.session.settings.queue(device, limits, topic, payload)

    def receive_override(self, payload: bytes, now: float, epoch: float) -> None:
        command = parse_override(payload, now, epoch)
        with self.lock:
            if self.session is not None:
                # A later command may replace demand but cannot undo a release.
                if command is OverrideAction.RELEASE:
                    self.session.released = True
                self.session.pending = command


OVERRIDE_DURATION = "0122"
MAX_OVERRIDE_SECONDS = 120
CANCEL_SECONDS = 1  # The ERV returns to base mode when this short timer expires.
RENEW_AT_SECONDS = 60
TIMER_TOLERANCE_SECONDS = 4
WRITE_SETTLE_SECONDS = 5


def override_write(seconds: int) -> bytes:
    duration = bytes.fromhex(OVERRIDE_DURATION) + bytes([SCALAR_SIZE]) + seconds.to_bytes(SCALAR_SIZE, "little")
    return bytes([Command.WRITE]) + duration + RequestedMode.OVERRIDE.field()


class TimedOverride:
    """Only control a timer we started. A relay or wall control can take over."""

    def __init__(self) -> None:
        self.command: OverrideCommand = OverrideAction.RELEASE
        self.owned_until = self.retry_at = 0.0
        self.remaining = 0
        self.reported = float("-inf")

    def release(self) -> None:
        self.command = OverrideAction.RELEASE
        self.owned_until = 0

    def touchscreen_takeover(self) -> None:
        self.release()
        # A zero reported before a touchscreen takeover cannot authorize a new start.
        self.reported = float("-inf")

    def observe(self, remaining: int, now: float) -> None:
        previous = self.remaining
        self.remaining, self.reported = remaining, now
        drift = abs(now + remaining - self.owned_until)
        # A confirmed timer can expire a few seconds before our estimate.
        expected_expiry = previous > 0 and drift <= TIMER_TOLERANCE_SECONDS
        if not remaining and self.retry_at <= now < self.owned_until and not expected_expiry:
            self.release()
            return
        if remaining > MAX_OVERRIDE_SECONDS or (
            now >= self.retry_at and (not remaining or drift > TIMER_TOLERANCE_SECONDS)
        ):
            self.owned_until = 0

    def duration(self, mode: Reading | None, now: float) -> int:
        if self.reported < self.retry_at or now - self.reported > MODE_MAX_AGE:
            return 0
        if self.command is OverrideAction.RELEASE:
            return 0
        owned = mode == ActiveMode.OVERRIDE and self.owned_until > now
        if self.command is OverrideAction.OFF or self.command.until <= now:
            return CANCEL_SECONDS if owned and self.remaining > CANCEL_SECONDS else 0
        seconds = min(MAX_OVERRIDE_SECONDS, math.ceil(self.command.until - now))
        if owned:
            if seconds < self.remaining - TIMER_TOLERANCE_SECONDS:
                return seconds
            if self.remaining > RENEW_AT_SECONDS or seconds <= self.remaining + TIMER_TOLERANCE_SECONDS:
                return 0
        elif mode not in MODE_CODES or self.remaining:
            return 0
        return seconds if seconds > CANCEL_SECONDS else 0

    def sent(self, seconds: int, now: float) -> None:
        self.owned_until = now + seconds
        self.retry_at = now + WRITE_SETTLE_SECONDS
        print(f"OVR requested {seconds}s, previous countdown {self.remaining}s", flush=True)


class MeasurementRefresh:
    """One request at a time, with a fresh touchscreen handoff for each one."""

    def __init__(self, limits: TargetSettings | None, connection: MqttConnection) -> None:
        self.connection = connection
        self.session: MqttSession | None = None
        self.override = TimedOverride()
        self.limits = limits
        self.next_target_read = float("inf")
        self.mode: Reading | None = None
        self.base_mode: Reading | None = None
        # There is no old base mode to clear before the first report.
        self.base_mode_at = float("inf")
        self.mode_at = self.last_sent = float("-inf")
        self.passive: dict[Register, tuple[float, Reading]] = {}
        self.pending: list[Register] = []
        self.retry: Register | None = None
        self.deadline = 0
        self.sent: float | None = None
        self.answered = False
        self.for_targets = False
        self.changes_cfm: AirflowTargetsCfm = {}
        self.target_writes: list[bytes] = []
        self.requested_mode: RequestedMode | None = None
        self.expected: Measurements = {}
        self.sample: Measurements = {}
        self.cancel_reason: str | None = None
        self.touch_reads = 0
        self.touch_pending = self.yielded = False
        self.handoff: float | None = None
        self.locked = False
        self.status: str | RefreshStatus = RefreshStatus.READY

    @property
    def writing(self) -> bool:
        return self.requested_mode is not None or bool(self.target_writes)

    @property
    def busy(self) -> bool:
        return self.writing or bool(self.pending)

    def finish_refresh(self, status: str | RefreshStatus) -> None:
        if any(self.sample.get(register) != self.expected[register] for register in MED_TARGETS if self.expected):
            status = f"{status}; MED not verified"
        if self.for_targets:
            print(f"ERV settings: {status}", flush=True)
        self.pending.clear()
        self.target_writes.clear()
        self.requested_mode = None
        self.sample.clear()
        self.changes_cfm = {}
        self.expected = {}
        self.for_targets = False
        self.cancel_reason = None
        self.sent = None
        self.status = status

    def cancel_refresh(self, reason: str) -> None:
        """Stop now, or after the touchscreen recovers from a request on the bus."""
        if self.sent is None:
            self.finish_refresh(reason)
        else:
            self.cancel_reason = reason

    def collect_sample(self) -> Measurements:
        sample = self.sample.copy()
        missing = [FIELDS[register].key for register in PROBE_ORDER if register not in sample]
        if missing:
            print(f"Refresh missing: {', '.join(sorted(missing))}", flush=True)
        if not missing:
            status = RefreshStatus.REFRESHED
        elif {Register.SUPPLY_AIRFLOW, Register.SUPPLY_FAN_SPEED} <= sample.keys():
            status = "Partial refresh; supply pair complete"
        elif sample:
            status = "Partial refresh; supply pair incomplete"
        else:
            status = "No readings; touchscreen recovered"
        self.finish_refresh(status)
        return sample

    def schedule_target_read(self, now: float) -> None:
        if self.limits is not None:
            self.next_target_read = min(self.next_target_read, now + TARGET_REREAD_DELAY)

    def override_seconds(self, now: float) -> int:
        if self.base_mode not in MODE_CODES or now - min(self.base_mode_at, self.mode_at) > MODE_MAX_AGE:
            return 0
        return self.override.duration(self.mode, now)

    def request_settings(self, now: float) -> None:
        """Consume override updates even while waiting to send a previous request."""
        ready = now - self.mode_at <= MODE_MAX_AGE and self.mode in RUNNING_MODES
        with self.connection.lock:
            session = self.session
            if session is None or session is not self.connection.session:
                return
            if session.released:
                self.override.release()
                session.released = False
            if session.pending is not None:
                self.override.command = session.pending
                session.pending = None
            if self.locked or self.busy:
                return
            settings = session.settings
            if not settings.order:
                if self.override_seconds(now):
                    self.requested_mode = RequestedMode.OVERRIDE
                elif not ready or now < self.next_target_read:
                    return
            elif settings.order[0] == Register.BASE_MODE:
                self.requested_mode = settings.pop_mode()
            else:
                self.changes_cfm = settings.pop_airflow_pair()
        self.for_targets = True
        if not ready:
            self.finish_refresh("Nothing changed; the ERV is not in a running mode")
        elif self.requested_mode is not None:
            self.start_reads((), now)
        else:
            self.next_target_read = now + TARGET_READ_INTERVAL
            self.start_reads(TARGETS, now)

    def start_reads(self, registers: Iterable[Register], now: float) -> None:
        self.pending = list(registers)
        self.sample.clear()
        self.retry = None
        self.deadline = now + REFRESH_TIMEOUT
        self.status = "Queued"

    def complete_targets(self, now: float) -> Measurements | None:
        sample = self.sample.copy()
        if self.writing:
            status = "No eligible handoff for a write"
        elif self.expected:
            if sample.keys() != self.expected.keys():
                status = "Targets written; not confirmed"
            elif sample != self.expected:
                status = "Targets differ from the requested values"
            else:
                status = "Targets confirmed"
        elif len(sample) != len(TARGETS):
            status = "Targets not changed; current values incomplete" if self.changes_cfm else "Targets partly read"
        elif self.limits is None or not self.changes_cfm:
            status = "Targets read"
        else:
            try:
                plan = plan_target_change(self.limits, sample, self.changes_cfm)
            except ValueError as error:
                status = f"Targets not changed; {error}"
            else:
                if plan.writes:
                    self.target_writes = plan.writes
                    self.expected = plan.expected
                    # Read all targets back, to find a reset of one that was not written.
                    self.start_reads(TARGETS, now)
                    return
                status = "Targets already set"
        # Only a change gets an early new read. An unreadable register must not cause a fast loop.
        if self.changes_cfm and len(sample) != len(TARGETS):
            self.schedule_target_read(now)
        self.finish_refresh(status)
        return sample

    def request_refresh(self, now: float) -> Measurements | None:
        if self.locked or self.busy:
            return
        if all(
            register in self.passive and now - self.passive[register][0] < PASSIVE_SAMPLE_MAX_AGE
            for register in PROBE_ORDER
        ):
            self.status = "Fresh touchscreen readings"
            return {register: self.passive[register][1] for register in PROBE_ORDER}
        elif now - self.last_sent < PROBE_COOLDOWN_SECONDS:
            self.status = RefreshStatus.COOLDOWN
        elif now - self.mode_at > MODE_MAX_AGE or self.mode not in RUNNING_MODES:
            self.status = "Waiting for a running mode"
        else:
            self.start_reads(PROBE_ORDER, now)

    def observe_frame(self, frame: bytes, now: float, report: DecodedFrame) -> None:
        decoded = report.readings
        target, sender = frame[FrameIndex.TARGET : FrameIndex.SENDER + 1]
        payload = frame[HEADER_SIZE:-TRAILER_SIZE]
        was_yielded = self.yielded
        self.yielded = sender == Address.TOUCHSCREEN and target == Address.ERV and payload == bytes((Command.RELEASE,))
        self.handoff = None
        if (sender == Address.PROBE or target == Address.PROBE) and (
            self.sent is None or sender != Address.ERV or target != Address.PROBE
        ):
            self.locked = True
            self.finish_refresh("Locked: probe address in use")
        if sender == Address.TOUCHSCREEN and target == Address.ERV and payload[:1] == bytes((Command.READ,)):
            self.touch_pending = True
        if sender == Address.TOUCHSCREEN and target == Address.ERV and payload[:1] == bytes((Command.WRITE,)):
            register = payload[1:3].hex()
            if register in TARGETS:
                print(f"Touchscreen wrote airflow targets: {payload.hex(' ')}", flush=True)
                self.schedule_target_read(now)
                # Do not overwrite a choice made on the touchscreen with older values.
                with self.connection.lock:
                    if self.connection.session is not None:
                        self.connection.session.settings = PendingSettings()
                if self.for_targets:
                    self.cancel_refresh("Targets changed on touchscreen; request canceled")
            elif register == OVERRIDE_DURATION:
                self.override.touchscreen_takeover()
            elif register == REQUESTED_MODE:
                if payload[1:] == RequestedMode.OVERRIDE.field():
                    self.override.touchscreen_takeover()
                print(f"Touchscreen wrote mode: {payload.hex(' ')}", flush=True)
                # Drop only a mode change. MED must still be restored after a MAX write.
                with self.connection.lock:
                    if self.connection.session is not None:
                        self.connection.session.settings.pop_mode()
                # The old base mode can be wrong until the next report.
                self.base_mode = None
                if self.requested_mode is not None and self.sent is None:
                    self.finish_refresh("Mode changed on touchscreen; request canceled")
        if sender == Address.ERV and target == Address.TOUCHSCREEN and payload[:1] == bytes((Command.REPLY,)):
            if self.touch_pending:
                self.touch_reads += 1
            self.touch_pending = False
            if Register.BASE_MODE in decoded:
                self.base_mode, self.base_mode_at = decoded[Register.BASE_MODE], now
            if report.remaining_seconds is not None:
                self.override.observe(report.remaining_seconds, now)
            mode = decoded.get(Register.ACTIVE_MODE)
            if mode is not None:
                if self.mode != mode:
                    self.passive.clear()
                    # Saved targets do not depend on the running mode.
                    if self.pending and not self.for_targets:
                        self.cancel_refresh("Mode changed; refresh canceled")
                self.mode, self.mode_at = mode, now
            for register, value in decoded.items():
                if register in PROBE_ORDER:
                    self.passive[register] = (now, value)
        if (
            self.sent is not None
            and sender == Address.ERV
            and target == Address.PROBE
            and now - self.sent <= REPLY_TIMEOUT
        ):
            if self.writing:
                self.answered = payload[:1] == bytes((Command.WRITE_ACK,))
            elif self.pending[0] in decoded:
                self.sample[self.pending[0]] = decoded[self.pending[0]]
                self.answered = True
        if (
            was_yielded
            and sender == Address.ERV
            and target == Address.TOUCHSCREEN
            and payload == bytes((Command.TAKE,))
            and not self.touch_pending
        ):
            self.handoff = now

    def advance_refresh(self, fd: int, now: float, buffer: bytearray) -> Measurements | None:
        if not self.busy:
            if self.status is RefreshStatus.COOLDOWN and now - self.last_sent >= PROBE_COOLDOWN_SECONDS:
                self.status = RefreshStatus.READY
            return
        if self.sent is not None:
            if (self.answered or now - self.sent >= REPLY_TIMEOUT) and self.touch_reads >= RECOVERY_EXCHANGES:
                self.sent = None
                if self.cancel_reason is not None:
                    self.finish_refresh(self.cancel_reason)
                    return
                if self.requested_mode is not None:
                    self.finish_refresh("Mode change accepted" if self.answered else "Mode change not acknowledged")
                    return
                if self.target_writes:
                    # Never resend a write. The reads that follow show whether it worked.
                    self.target_writes.pop(0)
                else:
                    register = self.pending.pop(0)
                    if not self.answered and self.retry is None:
                        self.retry = register
                        self.pending.append(register)
                    elif register == self.retry and self.answered:
                        print(f"Refresh recovered on retry: {FIELDS[register].key}", flush=True)
                if self.pending:
                    self.status = "Waiting for handoff"
                else:
                    return self.complete_targets(now) if self.for_targets else self.collect_sample()
            elif now - self.sent >= RECOVERY_TIMEOUT:
                self.locked = True
                self.finish_refresh("Locked: touchscreen did not recover")
            return
        if now >= self.deadline:
            if self.for_targets:
                return self.complete_targets(now)
            if self.sample:
                return self.collect_sample()
            self.finish_refresh("No eligible handoff")
            return
        seconds = 0
        if self.requested_mode is RequestedMode.OVERRIDE:
            seconds = self.override_seconds(now)
            if not seconds:
                self.finish_refresh("Override request superseded")
                return
        if self.requested_mode is not None and self.base_mode not in MODE_CODES:
            self.finish_refresh("Nothing changed; the ERV is in standby or its base mode is not known")
            return
        # MED must be restored after a MAX write, even if the ERV is now idle.
        restoring = len(self.target_writes) == 1 and not self.changes_cfm.keys().isdisjoint(MAX_TARGETS)
        if (
            self.handoff is None
            or (self.writing and not restoring and self.mode not in RUNNING_MODES)
            or now - self.mode_at > MODE_MAX_AGE
            or self.touch_reads < RECOVERY_EXCHANGES
            or self.touch_pending
            or buffer
            or time.monotonic() - self.handoff < HANDOFF_MIN_AGE
        ):
            return
        if self.requested_mode is not None:
            payload = override_write(seconds) if seconds else bytes([Command.WRITE]) + self.requested_mode.field()
        elif self.target_writes:
            payload = self.target_writes[0]
        else:
            payload = bytes((Command.READ,)) + bytes.fromhex(self.pending[0])
        request = bytes((FrameMarker.SYNC, Address.ERV, Address.PROBE, FrameMarker.SYNC, len(payload))) + payload
        packet = request + bytes(((1 - sum(request)) & BYTE_MASK, FrameMarker.END))
        try:
            # MQTT can supersede a prepared override right up to the nonblocking write.
            with self.connection.lock if seconds else nullcontext():
                if seconds and (
                    self.session is None
                    or self.session is not self.connection.session
                    or self.session.pending is not None
                ):
                    return
                # Include time spent waiting for the lock in the handoff window.
                max_age = WRITE_HANDOFF_MAX_AGE if self.writing else HANDOFF_MAX_AGE
                if select.select([fd], [], [], 0)[0] or time.monotonic() - self.handoff > max_age:
                    return
                written = os.write(fd, packet)
        except OSError:
            written = 0
        if written == len(packet):
            if self.writing:
                # MED must get its own time after a MAX write resets it.
                self.deadline = now + REFRESH_TIMEOUT
                self.status = "Writing settings"
            else:
                self.status = f"Reading {FIELDS[self.pending[0]].key.replace('_', ' ')}"
            self.sent = now
            if not self.for_targets:
                self.last_sent = now
            self.answered = False
            self.handoff = None
            self.touch_reads = 0
            if seconds:
                self.override.sent(seconds, now)
            return
        self.locked = True
        self.finish_refresh("Locked: serial write failed")


class Options(argparse.Namespace):
    config: Path


def main() -> None:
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
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{device.id}-serial-listener")
    if username is not None and username != "":
        client.username_pw_set(username, password)
    if broker.scheme == "mqtts":
        client.tls_set()
    client.will_set(device.availability_topic, "offline", qos=1, retain=True)
    requests: queue.Queue[bool] = queue.Queue(maxsize=1)
    connection = MqttConnection()

    def on_connect(
        client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.ConnectFlags,
        reason: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        publish_discovery(client, device, reason, poll_interval, probes_enabled, limits)
        if not reason.is_failure:
            if settings.polling.timed_override:
                client.subscribe(device.override_topic, qos=0)
            connection.connect()

    def on_disconnect(
        _client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.DisconnectFlags,
        _reason: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        connection.disconnect()

    def on_message(_client: mqtt.Client, _userdata: object, message: mqtt.MQTTMessage) -> None:
        if message.retain:
            return
        if message.topic == device.override_topic and settings.polling.timed_override:
            try:
                connection.receive_override(message.payload, time.monotonic(), time.time())
            except ValueError as error:
                print(f"Override rejected: {error}", flush=True)
        elif message.topic == device.refresh_topic:
            if message.payload == REFRESH_PAYLOAD.encode():
                with suppress(queue.Full):
                    requests.put_nowait(True)
        elif limits is not None:
            try:
                connection.receive_setting(device, limits, message.topic, message.payload)
            except ValueError as error:
                print(f"Command rejected: {error}", file=sys.stderr, flush=True)

    if probes_enabled:
        client.on_message = on_message
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.connect_async(host, port)
    access = os.O_RDWR if probes_enabled else os.O_RDONLY
    fd = os.open(settings.serial.port, access | os.O_NOCTTY | os.O_NONBLOCK)
    fcntl.ioctl(fd, termios.TIOCEXCL)
    tty.setraw(fd)
    attributes = termios.tcgetattr(fd)
    attributes[2] = (attributes[2] | termios.CLOCAL) & ~termios.HUPCL
    attributes[4] = attributes[5] = termios.B38400
    termios.tcsetattr(fd, termios.TCSANOW, attributes)
    client.loop_start()
    run_bridge(client, fd, device, probes_enabled, poll_interval, requests, connection, limits)


class PublishedReading(msgspec.Struct, frozen=True):
    time: float
    value: Reading


def run_bridge(
    client: mqtt.Client,
    fd: int,
    device: DeviceSettings,
    probes_enabled: bool,
    poll_interval: int,
    requests: queue.Queue[bool],
    connection: MqttConnection,
    limits: TargetSettings | None,
) -> None:
    buffer = bytearray()
    refresh = MeasurementRefresh(limits, connection)
    last_serial = last_wait = time.monotonic()
    next_poll = last_serial + PROBE_COOLDOWN_SECONDS if poll_interval else float("inf")
    last_publish: dict[Register, PublishedReading] = {}
    last_online: float | None = None
    last_status = None
    while True:
        now = time.monotonic()
        if now - last_serial > SERIAL_IDLE_TIMEOUT:
            if refresh.locked:
                print("Serial polling locked and bus silent; monitor stopped", file=sys.stderr, flush=True)
                return
            raise RuntimeError("No valid Broan traffic in 30 seconds")
        if refresh.session is not connection.session:
            refresh.session = connection.session
            refresh.override.release()
            last_publish.clear()
            last_online = None
            last_status = None
            # A report made while MQTT was down did not reach the broker.
            refresh.schedule_target_read(now)
        # Measurements get the next free slot, so target requests cannot hold them back.
        scheduled = not refresh.busy and now >= max(next_poll, refresh.last_sent + PROBE_COOLDOWN_SECONDS)
        if scheduled:
            next_poll = now + poll_interval
        if not client.is_connected():
            refresh.override.release()
            # MQTT can report online before the next connection callback.
            with connection.lock:
                if refresh.session is not None:
                    refresh.session.pending = None
                    if refresh.session.settings.order:
                        refresh.session.settings = PendingSettings()
        manual = False
        if not refresh.busy and client.is_connected():
            with suppress(queue.Empty):
                manual = requests.get_nowait()
        sample = None
        if (manual or scheduled) and client.is_connected():
            sample = refresh.request_refresh(now)
            if scheduled:
                print(f"Scheduled airflow and RPM: {refresh.status}", flush=True)
        if client.is_connected():
            refresh.request_settings(now)
        sample = refresh.advance_refresh(fd, time.monotonic(), buffer) or sample
        if sample is not None and client.is_connected():
            for register, value in sample.items():
                key = FIELDS[register].key
                if register in TARGETS:
                    published = publish_target(client, device, key, value)
                else:
                    published = client.publish(device.reading_topic(key), str(value))
                if published.rc == mqtt.MQTT_ERR_SUCCESS:
                    last_publish[register] = PublishedReading(now, value)
        if (
            probes_enabled
            and client.is_connected()
            and last_online is not None
            and last_status != refresh.status
            and client.publish(device.status_topic, refresh.status).rc == mqtt.MQTT_ERR_SUCCESS
        ):
            last_status = refresh.status
        if now - refresh.base_mode_at > BASE_MODE_EXPIRY and client.is_connected():
            # A select has no expiry in Home Assistant, so an old mode must be cleared here.
            refresh.base_mode, refresh.base_mode_at = None, now
            client.publish(device.reading_topic(FIELDS[Register.BASE_MODE].key), "Unknown")
        timeout = SERIAL_WAIT
        if refresh.busy and refresh.sent is None and refresh.handoff is not None:
            until_send = refresh.handoff + HANDOFF_MIN_AGE - time.monotonic()
            timeout = max(0, until_send) if until_send > HANDOFF_MIN_AGE - HANDOFF_MAX_AGE else timeout
        stalled = time.monotonic() - last_wait > MAX_STALL
        ready = select.select([fd], [], [], timeout)[0]
        last_wait = time.monotonic()
        if not ready:
            continue
        chunk = os.read(fd, RX_BUFFER_SIZE)
        if not chunk:
            raise RuntimeError("Serial adapter disconnected")
        # Time spent on MQTT below must count against the handoff window.
        now = time.monotonic()
        stalled = stalled or now - last_wait > MAX_STALL
        buffer.extend(chunk)
        for frame in extract_frames(buffer):
            last_serial = now
            decoded = decode_readings(frame)
            if probes_enabled:
                refresh.observe_frame(frame, now, decoded)
            if frame[FrameIndex.TARGET] == Address.PROBE:
                continue
            if not client.is_connected():
                last_publish.clear()
                last_online = None
                continue
            if (last_online is None or now - last_online >= AVAILABILITY_INTERVAL) and client.publish(
                device.availability_topic, "online", qos=1, retain=True
            ).rc == mqtt.MQTT_ERR_SUCCESS:
                last_online = now
            for register, value in decoded.readings.items():
                field = FIELDS[register]
                key = field.key
                previous = last_publish.get(register)
                previous_time = previous.time if previous is not None else 0
                previous_value = previous.value if previous is not None else None
                if field.expiry is None:
                    if (value != previous_value or now - previous_time >= TARGET_INTERVAL) and publish_target(
                        client, device, key, value
                    ).rc == mqtt.MQTT_ERR_SUCCESS:
                        last_publish[register] = PublishedReading(now, value)
                else:
                    # Publish each timer change so a one-second cancellation is visible in Home Assistant.
                    changed_status = (
                        register in MODE_OPTIONS or register in (Register.WARNING, Register.COUNTDOWN)
                    ) and value != previous_value
                    if (now - previous_time >= TELEMETRY_INTERVAL or changed_status) and client.publish(
                        device.reading_topic(key), str(value)
                    ).rc == mqtt.MQTT_ERR_SUCCESS:
                        last_publish[register] = PublishedReading(now, value)
        if stalled:
            refresh.handoff = None


if __name__ == "__main__":
    main()
