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
import tty
from collections.abc import Iterator
from contextlib import suppress
from datetime import UTC, datetime
from enum import IntEnum, StrEnum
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
    name: str = "Broan ERV"
    manufacturer: str = "Broan"
    model: str = "B160E75RS"
    id: str | None = None

    @property
    def identifier(self) -> str:
        return self.id if self.id is not None else f"broan_{self.model.lower()}"

    @property
    def topic(self) -> str:
        return f"erv/{self.identifier}"

    @property
    def availability_topic(self) -> str:
        return f"{self.topic}/availability"

    @property
    def refresh_topic(self) -> str:
        return f"{self.topic}/refresh_airflow"

    @property
    def status_topic(self) -> str:
        return f"{self.topic}/probe_status"


class Settings(msgspec.Struct, frozen=True):
    MQTT_URL: str
    MQTT_USERNAME: str | None = None
    MQTT_PASSWORD: str | None = None
    device: DeviceSettings = DeviceSettings()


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


class RefreshStatus(StrEnum):
    READY = "Ready"
    COOLDOWN = "Probe cooldown"
    REFRESHED = "Refreshed"


SOF = 1
HEADER_MARKER = 1
FOOTER = 4
BYTE_MASK = 0xFF
MIN_SCALAR = -100
MAX_SCALAR = 1000
MAX_HUMIDITY_PERCENT = 100
TARGET_INDEX = 1
SENDER_INDEX = 2
MARKER_INDEX = 3
PAYLOAD_LENGTH_INDEX = 4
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
MODE_MAX_AGE = 3
REFRESH_TIMEOUT = 10
REPLY_TIMEOUT = 0.5
RECOVERY_TIMEOUT = 3
RECOVERY_EXCHANGES = 3
PASSIVE_SAMPLE_MAX_AGE = 2

SUPPLY_AIRFLOW = "0510"
EXHAUST_AIRFLOW = "0610"
SUPPLY_FAN_SPEED = "0310"
EXHAUST_FAN_SPEED = "0410"
FAN_SPEED = (SUPPLY_FAN_SPEED, EXHAUST_FAN_SPEED)
POWER_REGISTER = "2350"
BASE_MODE_REGISTER = "0220"
ACTIVE_MODE_REGISTER = "0720"
TOUCHSCREEN_HUMIDITY = "0450"
FILTER_LIFE_REGISTER = "0830"
UPTIME_REGISTER = "1400"
WARNING_REGISTER = "1a00"
# Active probes share the wall controller's bus. Space refresh cycles so a
# collision or repeated manual requests cannot turn into back-to-back probes.
PROBE_COOLDOWN_SECONDS = 60
POLL_EXPIRY_GRACE_SECONDS = 60
RUNNING_MODES = frozenset(("Low", "Medium", "High", "Override"))
MODE = {0: "Idle", 1: "Low", 2: "High", 3: "Turbo", 4: "Medium", 5: "Override"}
BASE_MODE = {1: "Standby", 9: "MIN", 10: "MAX", 11: "MED"}
MODE_OPTIONS = {"base_mode": BASE_MODE, "active_mode": MODE}
FIELDS: dict[str, RegisterField] = {
    "01e0": RegisterField("Intake temperature", "intake_temperature", "°C", 60),
    SUPPLY_AIRFLOW: RegisterField("Supply airflow", "supply_airflow", "CFM", 60),
    EXHAUST_AIRFLOW: RegisterField("Exhaust airflow", "exhaust_airflow", "CFM", 60),
    SUPPLY_FAN_SPEED: RegisterField("Supply fan speed", "supply_fan_speed", "rpm", 60),
    EXHAUST_FAN_SPEED: RegisterField("Exhaust fan speed", "exhaust_fan_speed", "rpm", 60),
    POWER_REGISTER: RegisterField("Power draw", "power_draw", "W", 60),
    "0622": RegisterField("MED supply target", "med_supply_target", "CFM", None),
    "0822": RegisterField("MED exhaust target", "med_exhaust_target", "CFM", None),
    "0a50": RegisterField("MIN supply target", "min_supply_target", "CFM", None),
    "0b50": RegisterField("MIN exhaust target", "min_exhaust_target", "CFM", None),
    "0e50": RegisterField("MAX supply target", "max_supply_target", "CFM", None),
    "0f50": RegisterField("MAX exhaust target", "max_exhaust_target", "CFM", None),
    BASE_MODE_REGISTER: RegisterField("Base mode", "base_mode", None, 60),
    ACTIVE_MODE_REGISTER: RegisterField("Active mode", "active_mode", None, 60),
    TOUCHSCREEN_HUMIDITY: RegisterField("Touchscreen humidity", "touchscreen_humidity", "%", 90),
    "0550": RegisterField("Touchscreen temperature", "touchscreen_temperature", "°C", 90),
    FILTER_LIFE_REGISTER: RegisterField("Filter reminder countdown", "filter_countdown", "d", 90),
    UPTIME_REGISTER: RegisterField("Uptime", "uptime", "s", 90),
    WARNING_REGISTER: RegisterField("Warning code", "warning_code", None, 60),
}
PROBE_ORDER = (SUPPLY_AIRFLOW, EXHAUST_AIRFLOW, *FAN_SPEED, POWER_REGISTER)
PROBE_REGISTERS = {register: FIELDS[register].key for register in PROBE_ORDER}
TOUCHSCREEN_READINGS = {TOUCHSCREEN_HUMIDITY, "0550"}


def publish_target(
    client: mqtt.Client, device: DeviceSettings, key: str, value: Reading, timestamp: str
) -> mqtt.MQTTMessageInfo:
    payload = json.dumps(
        {
            "value": value,
            "last_reported_at": timestamp,
            "timestamp_source": "Serial observation",
        }
    )
    return client.publish(f"{device.topic}/last_reported/{key}", payload, qos=1, retain=True)


def publish_discovery(
    client: mqtt.Client, device: DeviceSettings, reason: mqtt.ReasonCode, poll_interval: int, probes_enabled: bool
) -> None:
    if reason.is_failure:
        print(f"MQTT connection refused: {reason}", file=sys.stderr, flush=True)
        return
    client.publish(device.availability_topic, "offline", qos=1, retain=True)
    device_info = {
        "identifiers": [device.identifier],
        "name": device.name,
        "manufacturer": device.manufacturer,
        "model": device.model,
    }
    for field in FIELDS.values():
        name, key, unit, expiry = field.name, field.key, field.unit, field.expiry
        config: dict[str, object] = {
            "name": name,
            "unique_id": f"{device.identifier}_{key}",
            "device": device_info,
        }
        if expiry is None:
            topic = f"{device.topic}/last_reported/{key}"
            config.update(
                state_topic=topic,
                value_template="{{ value_json.value }}",
                json_attributes_topic=topic,
                json_attributes_template=(
                    "{{ {'last_reported_at': value_json.last_reported_at,"
                    " 'timestamp_source': value_json.timestamp_source} | tojson }}"
                ),
            )
        else:
            if poll_interval and key in PROBE_REGISTERS.values():
                expiry = poll_interval + POLL_EXPIRY_GRACE_SECONDS
            config.update(
                state_topic=f"{device.topic}/{key}", availability_topic=device.availability_topic, expire_after=expiry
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
            if key.endswith("_target"):
                config["entity_category"] = "diagnostic"
        elif key in MODE_OPTIONS:
            config.update(
                device_class="enum",
                options=[*MODE_OPTIONS[key].values(), "Unknown"],
                icon="mdi:fan",
            )
        elif key == "warning_code":
            config.update(entity_category="diagnostic", icon="mdi:alert-outline")
        client.publish(f"homeassistant/sensor/{device.identifier}/{key}/config", json.dumps(config), qos=1, retain=True)
    if not probes_enabled:
        return
    commands: tuple[tuple[str, str, dict[str, object]], ...] = (
        (
            "button",
            "refresh_airflow",
            {
                "name": "Refresh airflow and RPM",
                "icon": "mdi:refresh",
                "command_topic": device.refresh_topic,
                "retain": False,
                "qos": 0,
            },
        ),
        (
            "sensor",
            "probe_status",
            {
                "name": "Serial refresh status",
                "state_topic": device.status_topic,
                "entity_category": "diagnostic",
            },
        ),
    )
    for kind, key, config in commands:
        config.update(
            unique_id=f"{device.identifier}_{key}", device=device_info, availability_topic=device.availability_topic
        )
        client.publish(f"homeassistant/{kind}/{device.identifier}/{key}/config", json.dumps(config), qos=1, retain=True)
    client.subscribe(device.refresh_topic, qos=0)


def extract_frames(buffer: bytearray) -> Iterator[bytes]:
    while len(buffer) >= FRAME_OVERHEAD:
        if buffer[0] != SOF or buffer[MARKER_INDEX] != HEADER_MARKER:
            del buffer[0]
            continue
        end = buffer[PAYLOAD_LENGTH_INDEX] + FRAME_OVERHEAD
        if len(buffer) < end:
            return
        frame = bytes(buffer[:end])
        if frame[-1] != FOOTER or ((1 - sum(frame[:-TRAILER_SIZE])) & BYTE_MASK) != frame[-TRAILER_SIZE]:
            del buffer[0]
            continue
        del buffer[:end]
        yield frame


class FrameReadings(msgspec.Struct):
    values: dict[str, Reading] = msgspec.field(default_factory=dict)
    active_mode: str | None = None


def decode_readings(frame: bytes) -> FrameReadings:
    touchscreen_write = (
        frame[TARGET_INDEX] == Address.ERV
        and frame[SENDER_INDEX] == Address.TOUCHSCREEN
        and frame[HEADER_SIZE] == Command.WRITE
    )
    erv_reply = frame[SENDER_INDEX] == Address.ERV and frame[HEADER_SIZE] == Command.REPLY
    if not (touchscreen_write or erv_reply):
        return FrameReadings()
    cursor = HEADER_SIZE + 1
    decoded = FrameReadings()
    while cursor + REGISTER_HEADER_SIZE <= len(frame) - TRAILER_SIZE:
        register = frame[cursor : cursor + 2].hex()
        length = frame[cursor + 2]
        end = cursor + REGISTER_HEADER_SIZE + length
        if end > len(frame) - TRAILER_SIZE:
            return FrameReadings()
        raw = frame[cursor + REGISTER_HEADER_SIZE : end]
        cursor = end
        if register not in FIELDS or (register in TOUCHSCREEN_READINGS) != touchscreen_write:
            continue
        if register in (BASE_MODE_REGISTER, ACTIVE_MODE_REGISTER) and length in (1, SCALAR_SIZE):
            code = int.from_bytes(raw, "little")
            value = MODE_OPTIONS[FIELDS[register].key].get(code, "Unknown")
            if register == ACTIVE_MODE_REGISTER:
                decoded.active_mode = value
        elif register in (FILTER_LIFE_REGISTER, UPTIME_REGISTER, WARNING_REGISTER) and length == SCALAR_SIZE:
            count = int.from_bytes(raw, "little")
            if register == FILTER_LIFE_REGISTER:
                value = round(count / SECONDS_PER_DAY, 2)
            elif register == UPTIME_REGISTER:
                value = count
            else:
                value = "OK" if count == NO_WARNING else f"W{count}"
        elif FIELDS[register].unit is not None and length == SCALAR_SIZE:
            (decoded_float,) = struct.unpack("<f", raw)
            if register in FAN_SPEED or register == POWER_REGISTER:
                if not math.isfinite(decoded_float) or decoded_float < 0:
                    continue
            elif not (MIN_SCALAR < decoded_float < MAX_SCALAR):
                continue
            if register == TOUCHSCREEN_HUMIDITY and not 0 <= decoded_float <= MAX_HUMIDITY_PERCENT:
                continue
            value = round(decoded_float, 2)
        else:
            continue
        decoded.values[FIELDS[register].key] = value
    return decoded if cursor == len(frame) - TRAILER_SIZE else FrameReadings()


class MeasurementRefresh:
    """One request at a time, with a fresh touchscreen handoff for each read."""

    def __init__(self) -> None:
        self.mode: str | None = None
        self.mode_at = self.last_sent = float("-inf")
        self.passive: dict[str, tuple[float, Reading]] = {}
        self.pending: list[str] = []
        self.deadline = 0
        self.sent: float | None = None
        self.sample: dict[str, Reading] = {}
        self.mode_changed = False
        self.touch_reads = 0
        self.touch_pending = self.yielded = False
        self.handoff: float | None = None
        self.locked = False
        self.status: str | RefreshStatus = RefreshStatus.READY

    def finish_refresh(self, status: str | RefreshStatus) -> None:
        self.pending.clear()
        self.sample.clear()
        self.sent = None
        self.status = status

    def collect_sample(self) -> dict[str, Reading]:
        sample = self.sample.copy()
        missing = PROBE_REGISTERS.values() - sample.keys()
        if missing:
            print(f"Refresh missing: {', '.join(sorted(missing))}", flush=True)
        if not missing:
            status = RefreshStatus.REFRESHED
        elif {FIELDS[SUPPLY_AIRFLOW].key, FIELDS[SUPPLY_FAN_SPEED].key} <= sample.keys():
            status = "Partial refresh; supply pair complete"
        elif sample:
            status = "Partial refresh; supply pair incomplete"
        else:
            status = "No readings; touchscreen recovered"
        self.finish_refresh(status)
        return sample

    def request_refresh(self, now: float) -> dict[str, Reading] | None:
        if self.locked or self.pending:
            return
        if all(
            key in self.passive and now - self.passive[key][0] < PASSIVE_SAMPLE_MAX_AGE
            for key in PROBE_REGISTERS.values()
        ):
            self.status = "Fresh touchscreen readings"
            return {key: self.passive[key][1] for key in PROBE_REGISTERS.values()}
        elif now - self.last_sent < PROBE_COOLDOWN_SECONDS:
            self.status = RefreshStatus.COOLDOWN
        elif now - self.mode_at > MODE_MAX_AGE or self.mode not in RUNNING_MODES:
            self.status = "Waiting for a running mode"
        else:
            self.pending = list(PROBE_REGISTERS)
            self.mode_changed = False
            self.deadline = now + REFRESH_TIMEOUT
            self.status = "Queued"

    def observe_frame(self, frame: bytes, now: float, decoded: FrameReadings) -> None:
        target, sender = frame[TARGET_INDEX : SENDER_INDEX + 1]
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
        if sender == Address.ERV and target == Address.TOUCHSCREEN and payload[:1] == bytes((Command.REPLY,)):
            if self.touch_pending:
                self.touch_reads += 1
            self.touch_pending = False
            mode = decoded.active_mode
            if mode is not None:
                if self.mode != mode:
                    self.passive.clear()
                    if self.pending and self.sent is None:
                        self.finish_refresh("Mode changed; refresh canceled")
                    elif self.sent is not None:
                        self.mode_changed = True
                self.mode, self.mode_at = mode, now
            for key, value in decoded.values.items():
                if key in PROBE_REGISTERS.values():
                    self.passive[key] = (now, value)
        if (
            self.sent is not None
            and sender == Address.ERV
            and target == Address.PROBE
            and now - self.sent <= REPLY_TIMEOUT
        ):
            key = PROBE_REGISTERS[self.pending[0]]
            if key in decoded.values:
                self.sample[key] = decoded.values[key]
        if (
            was_yielded
            and sender == Address.ERV
            and target == Address.TOUCHSCREEN
            and payload == bytes((Command.TAKE,))
            and not self.touch_pending
        ):
            self.handoff = now

    def advance_refresh(self, fd: int, now: float, buffer: bytearray) -> dict[str, Reading] | None:
        if not self.pending:
            if self.status is RefreshStatus.COOLDOWN and now - self.last_sent >= PROBE_COOLDOWN_SECONDS:
                self.status = RefreshStatus.READY
            return
        if self.sent is not None:
            key = PROBE_REGISTERS[self.pending[0]]
            if (key in self.sample or now - self.sent >= REPLY_TIMEOUT) and self.touch_reads >= RECOVERY_EXCHANGES:
                if self.mode_changed:
                    self.finish_refresh("Mode changed; refresh canceled")
                    return
                self.pending.pop(0)
                self.sent = None
                if self.pending:
                    self.status = "Waiting for handoff"
                else:
                    return self.collect_sample()
            elif now - self.sent >= RECOVERY_TIMEOUT:
                self.locked = True
                self.finish_refresh("Locked: touchscreen did not recover")
            return
        if now >= self.deadline:
            if self.sample:
                return self.collect_sample()
            self.finish_refresh("No eligible handoff")
            return
        if (
            self.handoff is None
            or not HANDOFF_MIN_AGE <= now - self.handoff <= HANDOFF_MAX_AGE
            or now - self.mode_at > MODE_MAX_AGE
            or self.touch_reads < RECOVERY_EXCHANGES
            or self.touch_pending
            or buffer
            or select.select([fd], [], [], 0)[0]
        ):
            return
        payload = bytes((Command.READ,)) + bytes.fromhex(self.pending[0])
        request = bytes((SOF, Address.ERV, Address.PROBE, HEADER_MARKER, len(payload))) + payload
        packet = request + bytes(((1 - sum(request)) & BYTE_MASK, FOOTER))
        self.sent = self.last_sent = now
        self.handoff = None
        self.touch_reads = 0
        self.status = f"Reading {PROBE_REGISTERS[self.pending[0]].replace('_', ' ')}"
        try:
            if os.write(fd, packet) == len(packet):
                return
        except OSError:
            pass
        self.locked = True
        self.finish_refresh("Locked: serial write failed")


class Options(argparse.Namespace):
    serial_port: str
    config: Path
    enable_probes: bool
    poll_interval: int


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("serial_port", help="Linux serial device path")
    parser.add_argument("--config", type=Path, required=True, help="MQTT settings JSON file")
    parser.add_argument("--enable-probes", action="store_true", help="allow manual serial reads")
    parser.add_argument(
        "--poll-interval", type=int, default=0, metavar="SECONDS", help="schedule serial reads (0 or at least 60)"
    )
    args = parser.parse_args(namespace=Options())
    poll_interval = args.poll_interval
    if poll_interval != 0 and poll_interval < PROBE_COOLDOWN_SECONDS:
        parser.error("--poll-interval must be 0 or at least 60")
    if poll_interval and not args.enable_probes:
        parser.error("--poll-interval requires --enable-probes")
    try:
        settings = msgspec.json.decode(args.config.read_bytes(), type=Settings)
        broker = urlparse(settings.MQTT_URL)
        host = broker.hostname
        port = broker.port or (8883 if broker.scheme == "mqtts" else 1883)
    except (OSError, ValueError, msgspec.DecodeError):
        parser.error("cannot read MQTT settings or parse MQTT_URL")
    if broker.scheme not in ("mqtt", "mqtts") or host is None:
        parser.error("MQTT_URL must use mqtt:// or mqtts:// and include a host")
    username, password = settings.MQTT_USERNAME, settings.MQTT_PASSWORD
    if password is not None and not bool(username):
        parser.error("MQTT_PASSWORD requires a username")
    device = settings.device
    if re.fullmatch(r"[a-z0-9][a-z0-9_-]*", device.identifier) is None:
        parser.error("device id must contain lowercase letters, digits, underscores or hyphens")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{device.identifier}-serial-listener")
    if username is not None and username != "":
        client.username_pw_set(username, password)
    if broker.scheme == "mqtts":
        client.tls_set()
    client.will_set(device.availability_topic, "offline", qos=1, retain=True)
    requests: queue.Queue[bool] = queue.Queue(maxsize=1)
    connected = threading.Event()

    def on_connect(
        client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.ConnectFlags,
        reason: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        publish_discovery(client, device, reason, poll_interval, args.enable_probes)
        if not reason.is_failure:
            connected.set()

    def on_message(_client: mqtt.Client, _userdata: object, message: mqtt.MQTTMessage) -> None:
        if message.topic == device.refresh_topic and message.payload == b"PRESS" and not message.retain:
            with suppress(queue.Full):
                requests.put_nowait(True)

    if args.enable_probes:
        client.on_message = on_message
    client.on_connect = on_connect
    client.connect_async(host, port)
    access = os.O_RDWR if args.enable_probes else os.O_RDONLY
    fd = os.open(args.serial_port, access | os.O_NOCTTY | os.O_NONBLOCK)
    fcntl.ioctl(fd, termios.TIOCEXCL)
    tty.setraw(fd)
    attributes = termios.tcgetattr(fd)
    attributes[2] = (attributes[2] | termios.CLOCAL) & ~termios.HUPCL
    attributes[4] = attributes[5] = termios.B38400
    termios.tcsetattr(fd, termios.TCSANOW, attributes)
    client.loop_start()
    run_bridge(client, fd, device, args.enable_probes, poll_interval, requests, connected)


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
    connected: threading.Event,
) -> None:
    buffer = bytearray()
    refresh = MeasurementRefresh()
    last_serial = time.monotonic()
    next_poll = last_serial + PROBE_COOLDOWN_SECONDS if poll_interval else float("inf")
    last_publish: dict[str, PublishedReading] = {}
    last_status = None
    while True:
        now = time.monotonic()
        if now - last_serial > SERIAL_IDLE_TIMEOUT:
            if refresh.locked:
                print("Serial polling locked and bus silent; monitor stopped", file=sys.stderr, flush=True)
                return
            raise RuntimeError("No valid Broan traffic in 30 seconds")
        if connected.is_set():
            connected.clear()
            last_publish.clear()
            last_status = None
        scheduled = now >= max(next_poll, refresh.last_sent + PROBE_COOLDOWN_SECONDS)
        if scheduled:
            next_poll = now + poll_interval
        manual = False
        try:
            requests.get_nowait()
        except queue.Empty:
            pass
        else:
            manual = True
        sample = None
        if (manual or scheduled) and client.is_connected():
            sample = refresh.request_refresh(now)
            if scheduled:
                print(f"Scheduled airflow and RPM: {refresh.status}", flush=True)
        sample = refresh.advance_refresh(fd, now, buffer) or sample
        if sample is not None and client.is_connected():
            for key, value in sample.items():
                if client.publish(f"{device.topic}/{key}", str(value)).rc == mqtt.MQTT_ERR_SUCCESS:
                    last_publish[key] = PublishedReading(now, value)
        if (
            probes_enabled
            and client.is_connected()
            and "availability" in last_publish
            and last_status != refresh.status
            and client.publish(device.status_topic, refresh.status).rc == mqtt.MQTT_ERR_SUCCESS
        ):
            last_status = refresh.status
        timeout = SERIAL_WAIT
        if refresh.pending and refresh.sent is None and refresh.handoff is not None:
            until_send = refresh.handoff + HANDOFF_MIN_AGE - time.monotonic()
            timeout = max(0, until_send) if until_send > HANDOFF_MIN_AGE - HANDOFF_MAX_AGE else timeout
        if not select.select([fd], [], [], timeout)[0]:
            continue
        chunk = os.read(fd, RX_BUFFER_SIZE)
        if not chunk:
            raise RuntimeError("Serial adapter disconnected")
        buffer.extend(chunk)
        for frame in extract_frames(buffer):
            now = time.monotonic()
            last_serial = now
            decoded = decode_readings(frame)
            if probes_enabled:
                refresh.observe_frame(frame, now, decoded)
            if frame[TARGET_INDEX] == Address.PROBE:
                continue
            if not client.is_connected():
                last_publish.clear()
                continue
            if (
                now - last_publish.get("availability", PublishedReading(0, "offline")).time >= AVAILABILITY_INTERVAL
                and client.publish(device.availability_topic, "online", qos=1, retain=True).rc == mqtt.MQTT_ERR_SUCCESS
            ):
                last_publish["availability"] = PublishedReading(now, "online")
            for key, value in decoded.values.items():
                previous = last_publish.get(key)
                previous_time = previous.time if previous is not None else 0
                previous_value = previous.value if previous is not None else None
                if key.endswith("_target"):
                    if value != previous_value or now - previous_time >= TARGET_INTERVAL:
                        report_time = datetime.now(UTC).isoformat(timespec="seconds")
                        if publish_target(client, device, key, value, report_time).rc == mqtt.MQTT_ERR_SUCCESS:
                            last_publish[key] = PublishedReading(now, value)
                else:
                    changed_status = (key in MODE_OPTIONS or key == "warning_code") and value != previous_value
                    if (now - previous_time >= TELEMETRY_INTERVAL or changed_status) and client.publish(
                        f"{device.topic}/{key}", str(value)
                    ).rc == mqtt.MQTT_ERR_SUCCESS:
                        last_publish[key] = PublishedReading(now, value)


if __name__ == "__main__":
    main()
