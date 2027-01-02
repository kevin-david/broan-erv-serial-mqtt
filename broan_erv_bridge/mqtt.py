"""Home Assistant discovery, MQTT sessions and telemetry publishing."""

import json
import queue
import sys
import threading
import time
from contextlib import suppress
from datetime import UTC, datetime

import msgspec
import paho.mqtt.client as mqtt

from .config import Broker, DeviceSettings, Settings, TargetSettings
from .control import OverrideAction, OverrideCommand, PendingSettings, parse_override
from .protocol import (
    FIELDS,
    MODE_CODES,
    MODE_OPTIONS,
    PROBE_ORDER,
    TARGET_BY_KEY,
    TARGETS,
    Measurements,
    Reading,
    Register,
)

AVAILABILITY_INTERVAL = 10
TELEMETRY_INTERVAL = 10
TARGET_INTERVAL = 60
POLL_EXPIRY_GRACE_SECONDS = 60
# Home Assistant sends this when someone presses the refresh button.
REFRESH_PAYLOAD = "PRESS"
TARGET_ATTRIBUTES = (
    "{{ {'last_reported_at': value_json.last_reported_at, 'timestamp_source': value_json.timestamp_source} | tojson }}"
)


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


def create_client(
    settings: Settings, broker: Broker, requests: queue.Queue[bool], connection: MqttConnection
) -> mqtt.Client:
    device = settings.device
    limits = settings.writable_targets
    probes_enabled = settings.polling.enabled
    poll_interval = settings.polling.interval_seconds
    username, password = settings.mqtt.username, settings.mqtt.password
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{device.id}-serial-listener")
    if username is not None and username != "":
        client.username_pw_set(username, password)
    if broker.tls:
        client.tls_set()
    client.will_set(device.availability_topic, "offline", qos=1, retain=True)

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
    client.connect_async(broker.host, broker.port)
    return client


class PublishedReading(msgspec.Struct, frozen=True):
    time: float
    value: Reading


class Publisher:
    """Track what this MQTT session has successfully published."""

    def __init__(self, client: mqtt.Client, device: DeviceSettings) -> None:
        self.client = client
        self.device = device
        self.last_publish: dict[Register, PublishedReading] = {}
        self.last_online: float | None = None
        self.last_status: str | None = None

    def sample(self, sample: Measurements, now: float) -> None:
        client, device = self.client, self.device
        for register, value in sample.items():
            key = FIELDS[register].key
            if register in TARGETS:
                published = publish_target(client, device, key, value)
            else:
                published = client.publish(device.reading_topic(key), str(value))
            if published.rc == mqtt.MQTT_ERR_SUCCESS:
                self.last_publish[register] = PublishedReading(now, value)

    def clear_base_mode(self) -> None:
        # Home Assistant selects have no expiry.
        self.client.publish(self.device.reading_topic(FIELDS[Register.BASE_MODE].key), "Unknown")

    def status(self, status: str) -> None:
        if (
            self.last_online is not None
            and self.last_status != status
            and self.client.publish(self.device.status_topic, status).rc == mqtt.MQTT_ERR_SUCCESS
        ):
            self.last_status = status

    def observe(self, readings: Measurements, now: float) -> None:
        client, device = self.client, self.device
        if not client.is_connected():
            self.last_publish.clear()
            self.last_online = None
            return
        if (self.last_online is None or now - self.last_online >= AVAILABILITY_INTERVAL) and client.publish(
            device.availability_topic, "online", qos=1, retain=True
        ).rc == mqtt.MQTT_ERR_SUCCESS:
            self.last_online = now
        for register, value in readings.items():
            field = FIELDS[register]
            key = field.key
            previous = self.last_publish.get(register)
            previous_time = previous.time if previous is not None else 0
            previous_value = previous.value if previous is not None else None
            if field.expiry is None:
                if (value != previous_value or now - previous_time >= TARGET_INTERVAL) and publish_target(
                    client, device, key, value
                ).rc == mqtt.MQTT_ERR_SUCCESS:
                    self.last_publish[register] = PublishedReading(now, value)
            else:
                # Publish each timer change so a one-second cancellation is visible in Home Assistant.
                changed_status = (
                    register in MODE_OPTIONS or register in (Register.WARNING, Register.COUNTDOWN)
                ) and value != previous_value
                if (now - previous_time >= TELEMETRY_INTERVAL or changed_status) and client.publish(
                    device.reading_topic(key), str(value)
                ).rc == mqtt.MQTT_ERR_SUCCESS:
                    self.last_publish[register] = PublishedReading(now, value)
