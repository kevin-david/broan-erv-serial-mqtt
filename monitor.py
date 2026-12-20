"""Publish observed Broan replies to Home Assistant over MQTT."""

import argparse
import fcntl
import json
import math
import os
import queue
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
from pathlib import Path
from urllib.parse import urlparse

import paho.mqtt.client as mqtt

type Reading = str | int | float
type RegisterField = tuple[str, str, str | None, int | None]

DEVICE = "broan_b160e75rs"
ROOT = f"erv/{DEVICE}"
AVAILABILITY = f"{ROOT}/availability"
REFRESH = f"{ROOT}/refresh_airflow"
PROBE_STATUS = f"{ROOT}/probe_status"
FAN_SPEED = ("0310", "0410")
POWER_REGISTER = "2350"
PROBE_COOLDOWN_SECONDS = 60
POLL_EXPIRY_GRACE_SECONDS = 60
DEVICE_INFO = {
    "identifiers": [DEVICE],
    "name": "Broan ERV",
    "manufacturer": "Broan",
    "model": "B160E75RS",
}
MODE = {0: "Idle", 1: "Low", 2: "High", 3: "Turbo", 4: "Medium", 5: "Override"}
BASE_MODE = {1: "Standby", 9: "MIN", 10: "MAX", 11: "MED"}
MODE_OPTIONS = {"base_mode": BASE_MODE, "active_mode": MODE}
FIELDS: dict[str, RegisterField] = {
    "01e0": ("Intake temperature", "intake_temperature", "°C", 60),
    "0510": ("Supply airflow", "supply_airflow", "CFM", 60),
    "0610": ("Exhaust airflow", "exhaust_airflow", "CFM", 60),
    "0310": ("Supply fan speed", "supply_fan_speed", "rpm", 60),
    "0410": ("Exhaust fan speed", "exhaust_fan_speed", "rpm", 60),
    POWER_REGISTER: ("Power draw", "power_draw", "W", 60),
    "0622": ("MED supply target", "med_supply_target", "CFM", None),
    "0822": ("MED exhaust target", "med_exhaust_target", "CFM", None),
    "0a50": ("MIN supply target", "min_supply_target", "CFM", None),
    "0b50": ("MIN exhaust target", "min_exhaust_target", "CFM", None),
    "0e50": ("MAX supply target", "max_supply_target", "CFM", None),
    "0f50": ("MAX exhaust target", "max_exhaust_target", "CFM", None),
    "0220": ("Base mode", "base_mode", None, 60),
    "0720": ("Active mode", "active_mode", None, 60),
    "0450": ("Touchscreen humidity", "touchscreen_humidity", "%", 90),
    "0550": ("Touchscreen temperature", "touchscreen_temperature", "°C", 90),
    "0830": ("Filter reminder countdown", "filter_countdown", "d", 90),
    "1400": ("Uptime", "uptime", "s", 90),
    "1a00": ("Warning code", "warning_code", None, 60),
}
PROBE_ORDER = ("0510", "0610", *FAN_SPEED, POWER_REGISTER)
PROBE_REGISTERS = {register: FIELDS[register][1] for register in PROBE_ORDER}
TOUCHSCREEN_READINGS = {"0450", "0550"}


def publish_target(client: mqtt.Client, key: str, value: Reading, timestamp: str) -> mqtt.MQTTMessageInfo:
    payload = json.dumps(
        {
            "value": value,
            "last_reported_at": timestamp,
            "timestamp_source": "Serial observation",
        }
    )
    return client.publish(f"{ROOT}/last_reported/{key}", payload, qos=1, retain=True)


def discovery(client: mqtt.Client, reason: mqtt.ReasonCode, poll_interval: int, probes_enabled: bool) -> None:
    if reason.is_failure:
        print(f"MQTT connection refused: {reason}", file=sys.stderr, flush=True)
        return
    client.publish(AVAILABILITY, "offline", qos=1, retain=True)
    for name, key, unit, expiry in FIELDS.values():
        config: dict[str, object] = {
            "name": name,
            "unique_id": f"{DEVICE}_{key}",
            "device": DEVICE_INFO,
        }
        if expiry is None:
            topic = f"{ROOT}/last_reported/{key}"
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
            config.update(state_topic=f"{ROOT}/{key}", availability_topic=AVAILABILITY, expire_after=expiry)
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
        client.publish(f"homeassistant/sensor/{DEVICE}/{key}/config", json.dumps(config), qos=1, retain=True)
    if not probes_enabled:
        return
    commands: tuple[tuple[str, str, dict[str, object]], ...] = (
        (
            "button",
            "refresh_airflow",
            {
                "name": "Refresh airflow and RPM",
                "icon": "mdi:refresh",
                "command_topic": REFRESH,
                "retain": False,
                "qos": 0,
            },
        ),
        (
            "sensor",
            "probe_status",
            {
                "name": "Serial refresh status",
                "state_topic": PROBE_STATUS,
                "entity_category": "diagnostic",
            },
        ),
    )
    for kind, key, config in commands:
        config.update(unique_id=f"{DEVICE}_{key}", device=DEVICE_INFO, availability_topic=AVAILABILITY)
        client.publish(f"homeassistant/{kind}/{DEVICE}/{key}/config", json.dumps(config), qos=1, retain=True)
    client.subscribe(REFRESH, qos=0)


def frames(buffer: bytearray) -> Iterator[bytes]:
    while len(buffer) >= 7:
        if buffer[0] != 1 or buffer[3] != 1:
            del buffer[0]
            continue
        end = buffer[4] + 7
        if len(buffer) < end:
            return
        frame = bytes(buffer[:end])
        if frame[-1] != 4 or ((1 - sum(frame[:-2])) & 255) != frame[-2]:
            del buffer[0]
            continue
        del buffer[:end]
        yield frame


def readings(frame: bytes) -> Iterator[tuple[str, Reading]]:
    touchscreen_write = frame[1:3] == b"\x10\x12" and frame[5] == 0x40
    erv_reply = frame[2] == 0x10 and frame[5] == 0x21
    if not (touchscreen_write or erv_reply):
        return
    cursor = 6
    decoded: list[tuple[str, Reading]] = []
    while cursor + 3 <= len(frame) - 2:
        register = frame[cursor : cursor + 2].hex()
        length = frame[cursor + 2]
        end = cursor + 3 + length
        if end > len(frame) - 2:
            return
        raw = frame[cursor + 3 : end]
        cursor = end
        if register not in FIELDS or (register in TOUCHSCREEN_READINGS) != touchscreen_write:
            continue
        if register in ("0220", "0720") and length in (1, 4):
            code = int.from_bytes(raw, "little")
            value = MODE_OPTIONS[FIELDS[register][1]].get(code, "Unknown")
        elif register in ("0830", "1400", "1a00") and length == 4:
            count = int.from_bytes(raw, "little")
            if register == "0830":
                value = round(count / 86_400, 2)
            elif register == "1400":
                value = count
            else:
                value = "OK" if count == 0xFFFFFFFF else f"W{count}"
        elif FIELDS[register][2] is not None and length == 4:
            (decoded_float,) = struct.unpack("<f", raw)
            if register in FAN_SPEED or register == POWER_REGISTER:
                if not math.isfinite(decoded_float) or decoded_float < 0:
                    continue
            elif not (-100 < decoded_float < 1000):
                continue
            if register == "0450" and not 0 <= decoded_float <= 100:
                continue
            value = round(decoded_float, 2)
        else:
            continue
        decoded.append((FIELDS[register][1], value))
    if cursor == len(frame) - 2:
        yield from decoded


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
        self.status = "Ready"

    def finish(self, status: str) -> None:
        self.pending.clear()
        self.sample.clear()
        self.sent = None
        self.status = status

    def finish_sample(self) -> dict[str, Reading]:
        sample = self.sample.copy()
        missing = PROBE_REGISTERS.values() - sample.keys()
        if missing:
            print(f"Refresh missing: {', '.join(sorted(missing))}", flush=True)
        if not missing:
            status = "Refreshed"
        elif {"supply_airflow", "supply_fan_speed"} <= sample.keys():
            status = "Partial refresh; supply pair complete"
        elif sample:
            status = "Partial refresh; supply pair incomplete"
        else:
            status = "No readings; touchscreen recovered"
        self.finish(status)
        return sample

    def request(self, now: float) -> dict[str, Reading] | None:
        if self.locked or self.pending:
            return
        if all(key in self.passive and now - self.passive[key][0] < 2 for key in PROBE_REGISTERS.values()):
            self.status = "Fresh touchscreen readings"
            return {key: self.passive[key][1] for key in PROBE_REGISTERS.values()}
        elif now - self.last_sent < PROBE_COOLDOWN_SECONDS:
            self.status = "Probe cooldown"
        elif now - self.mode_at > 3 or self.mode not in ("Low", "Medium", "High", "Override"):
            self.status = "Waiting for a running mode"
        else:
            self.pending = list(PROBE_REGISTERS)
            self.mode_changed = False
            self.deadline = now + 10
            self.status = "Queued"

    def observe(self, frame: bytes, now: float, decoded: dict[str, Reading]) -> None:
        target, sender = frame[1:3]
        payload = frame[5:-2]
        was_yielded = self.yielded
        self.yielded = sender == 0x12 and target == 0x10 and payload == b"\x04"
        self.handoff = None
        if (sender == 0x13 or target == 0x13) and (self.sent is None or sender != 0x10 or target != 0x13):
            self.locked = True
            self.finish("Locked: probe address in use")
        if sender == 0x12 and target == 0x10 and payload[:1] == b"\x20":
            self.touch_pending = True
        if sender == 0x10 and target == 0x12 and payload[:1] == b"\x21":
            if self.touch_pending:
                self.touch_reads += 1
            self.touch_pending = False
            for key, value in decoded.items():
                if key == "active_mode" and isinstance(value, str):
                    if self.mode != value:
                        self.passive.clear()
                        if self.pending and self.sent is None:
                            self.finish("Mode changed; refresh canceled")
                        elif self.sent is not None:
                            self.mode_changed = True
                    self.mode, self.mode_at = value, now
                elif key in PROBE_REGISTERS.values():
                    self.passive[key] = (now, value)
        if self.sent is not None and sender == 0x10 and target == 0x13 and now - self.sent <= 0.5:
            key = PROBE_REGISTERS[self.pending[0]]
            if key in decoded:
                self.sample[key] = decoded[key]
        if was_yielded and sender == 0x10 and target == 0x12 and payload == b"\x05" and not self.touch_pending:
            self.handoff = now

    def tick(self, fd: int, now: float, buffer: bytearray) -> dict[str, Reading] | None:
        if not self.pending:
            if self.status == "Probe cooldown" and now - self.last_sent >= PROBE_COOLDOWN_SECONDS:
                self.status = "Ready"
            return
        if self.sent is not None:
            key = PROBE_REGISTERS[self.pending[0]]
            if (key in self.sample or now - self.sent >= 0.5) and self.touch_reads >= 3:
                if self.mode_changed:
                    self.finish("Mode changed; refresh canceled")
                    return
                self.pending.pop(0)
                self.sent = None
                if self.pending:
                    self.status = "Waiting for handoff"
                else:
                    return self.finish_sample()
            elif now - self.sent >= 3:
                self.locked = True
                self.finish("Locked: touchscreen did not recover")
            return
        if now >= self.deadline:
            if self.sample:
                return self.finish_sample()
            self.finish("No eligible handoff")
            return
        if (
            self.handoff is None
            or not 0.005 <= now - self.handoff <= 0.008
            or now - self.mode_at > 3
            or self.touch_reads < 3
            or self.touch_pending
            or buffer
            or select.select([fd], [], [], 0)[0]
        ):
            return
        request = bytes((1, 0x10, 0x13, 1, 3, 0x20)) + bytes.fromhex(self.pending[0])
        packet = request + bytes(((1 - sum(request)) & 255, 4))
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
        self.finish("Locked: serial write failed")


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
        payload: object = json.loads(args.config.read_text())
    except (OSError, ValueError):
        parser.error("cannot read MQTT settings")
    if not isinstance(payload, dict):
        parser.error("MQTT settings must be a JSON object")
    address: object = payload.get("MQTT_URL")
    if not isinstance(address, str):
        parser.error("MQTT_URL must be a string")
    try:
        broker = urlparse(address)
        host = broker.hostname
        port = broker.port or (8883 if broker.scheme == "mqtts" else 1883)
    except ValueError:
        parser.error("cannot parse MQTT_URL")
    if broker.scheme not in ("mqtt", "mqtts") or host is None:
        parser.error("MQTT_URL must use mqtt:// or mqtts:// and include a host")
    username: object = payload.get("MQTT_USERNAME")
    password: object = payload.get("MQTT_PASSWORD")
    if username is not None and not isinstance(username, str):
        parser.error("MQTT_USERNAME must be a string")
    if password is not None and (not isinstance(password, str) or not bool(username)):
        parser.error("MQTT_PASSWORD requires a username and must be a string")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="broan-erv-serial-listener")
    if username is not None and username != "":
        client.username_pw_set(username, password)
    if broker.scheme == "mqtts":
        client.tls_set()
    client.will_set(AVAILABILITY, "offline", qos=1, retain=True)
    requests: queue.Queue[bool] = queue.Queue(maxsize=1)
    connected = threading.Event()

    def on_connect(
        client: mqtt.Client,
        _userdata: object,
        _flags: mqtt.ConnectFlags,
        reason: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        discovery(client, reason, poll_interval, args.enable_probes)
        if not reason.is_failure:
            connected.set()

    def on_message(_client: mqtt.Client, _userdata: object, message: mqtt.MQTTMessage) -> None:
        if message.topic == REFRESH and message.payload == b"PRESS" and not message.retain:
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
    buffer = bytearray()
    refresh = MeasurementRefresh()
    last_serial = time.monotonic()
    next_poll = last_serial + PROBE_COOLDOWN_SECONDS if poll_interval else float("inf")
    last_publish: dict[str, tuple[float, Reading]] = {}
    last_status = None
    while True:
        now = time.monotonic()
        if now - last_serial > 30:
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
            sample = refresh.request(now)
            if scheduled:
                print(f"Scheduled airflow and RPM: {refresh.status}", flush=True)
        sample = refresh.tick(fd, now, buffer) or sample
        if sample is not None and client.is_connected():
            for key, value in sample.items():
                if client.publish(f"{ROOT}/{key}", str(value)).rc == mqtt.MQTT_ERR_SUCCESS:
                    last_publish[key] = (now, value)
        if (
            args.enable_probes
            and client.is_connected()
            and "availability" in last_publish
            and last_status != refresh.status
            and client.publish(PROBE_STATUS, refresh.status).rc == mqtt.MQTT_ERR_SUCCESS
        ):
            last_status = refresh.status
        timeout = 0.1
        if refresh.pending and refresh.sent is None and refresh.handoff is not None:
            until_send = refresh.handoff + 0.005 - time.monotonic()
            timeout = max(0, until_send) if until_send > -0.003 else timeout
        if not select.select([fd], [], [], timeout)[0]:
            continue
        chunk = os.read(fd, 4096)
        if not chunk:
            raise RuntimeError("Serial adapter disconnected")
        buffer.extend(chunk)
        for frame in frames(buffer):
            now = time.monotonic()
            last_serial = now
            values = dict(readings(frame))
            if args.enable_probes:
                refresh.observe(frame, now, values)
            if frame[1] == 0x13:
                continue
            if not client.is_connected():
                last_publish.clear()
                continue
            if (
                now - last_publish.get("availability", (0, None))[0] >= 10
                and client.publish(AVAILABILITY, "online", qos=1, retain=True).rc == mqtt.MQTT_ERR_SUCCESS
            ):
                last_publish["availability"] = (now, "online")
            for key, value in values.items():
                previous_time, previous_value = last_publish.get(key, (0, None))
                if key.endswith("_target"):
                    if value != previous_value or now - previous_time >= 60:
                        report_time = datetime.now(UTC).isoformat(timespec="seconds")
                        if publish_target(client, key, value, report_time).rc == mqtt.MQTT_ERR_SUCCESS:
                            last_publish[key] = (now, value)
                else:
                    changed_status = (key in MODE_OPTIONS or key == "warning_code") and value != previous_value
                    if (now - previous_time >= 10 or changed_status) and client.publish(
                        f"{ROOT}/{key}", str(value)
                    ).rc == mqtt.MQTT_ERR_SUCCESS:
                        last_publish[key] = (now, value)


if __name__ == "__main__":
    main()
