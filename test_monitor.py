import os
import pty
import queue
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Sequence
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import override
from unittest.mock import patch

import msgspec
import paho.mqtt.client as mqtt

import monitor


def packet(target: int, sender: int, payload: bytes) -> bytes:
    body = bytes((1, target, sender, 1, len(payload))) + payload
    return body + bytes(((1 - sum(body)) & 255, 4))


def reading(target: int, register: str, value: float) -> bytes:
    return packet(target, 0x10, bytes.fromhex(f"21 {register} 04") + struct.pack("<f", value))


class PassiveBridgeTest(unittest.TestCase):
    def test_serial_capture_reaches_mqtt_discovery_and_telemetry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config_dir = Path(directory)
            with socket.socket() as reservation:
                reservation.bind(("127.0.0.1", 0))
                port = reservation.getsockname()[1]
            broker = subprocess.Popen(["mosquitto", "-p", str(port)])
            self.addCleanup(stop_process, broker)
            deadline = time.monotonic() + 5
            while True:
                try:
                    with closing(socket.create_connection(("127.0.0.1", port), timeout=0.1)):
                        break
                except OSError:
                    if broker.poll() is not None or time.monotonic() >= deadline:
                        self.fail("Mosquitto did not start")
                    time.sleep(0.02)

            messages: queue.Queue[tuple[str, bytes]] = queue.Queue()
            subscribed = threading.Event()
            client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

            def receive(_client: mqtt.Client, _userdata: object, message: mqtt.MQTTMessage) -> None:
                messages.put((message.topic, message.payload))

            def acknowledge(
                _client: mqtt.Client,
                _userdata: object,
                _mid: int,
                _reasons: list[mqtt.ReasonCode],
                _properties: mqtt.Properties | None,
            ) -> None:
                subscribed.set()

            client.on_message = receive
            client.on_subscribe = acknowledge
            client.connect("127.0.0.1", port)
            client.subscribe("#")
            client.loop_start()
            self.addCleanup(client.loop_stop)
            self.addCleanup(client.disconnect)
            self.assertTrue(subscribed.wait(5), "MQTT subscription did not start")

            probe_topics = (
                "homeassistant/button/attic/refresh_airflow/config",
                "homeassistant/sensor/attic/probe_status/config",
            )
            number_topic = "homeassistant/number/attic/med_supply_target/config"
            stale_config = b'{"name":"Previous active configuration"}'
            for topic in (*probe_topics, number_topic):
                published = client.publish(topic, stale_config, qos=1, retain=True)
                published.wait_for_publish(timeout=5)
                self.assertTrue(published.is_published())
                self.assertEqual(messages.get(timeout=5), (topic, stale_config))

            master, slave = pty.openpty()
            self.addCleanup(os.close, master)
            self.addCleanup(os.close, slave)
            config = config_dir / "settings.toml"
            config.write_text(
                f"""
[mqtt]
url = "mqtt://127.0.0.1:{port}"

[device]
id = "attic"
name = "Attic ERV"
manufacturer = "Broan"
model = "B160E75RS"

[serial]
port = "{os.ttyname(slave)}"

[polling]
enabled = false
interval_seconds = 0
"""
            )
            bridge = subprocess.Popen([sys.executable, str(Path(monitor.__file__)), "--config", str(config)])
            self.addCleanup(stop_process, bridge)

            discovery_topic = "homeassistant/sensor/attic/power_draw/config"
            deadline = time.monotonic() + 5

            def next_payload(topic: str) -> bytes:
                while True:
                    received, payload = messages.get(timeout=max(0, deadline - time.monotonic()))
                    if received == topic:
                        return payload

            discovery = msgspec.json.decode(next_payload(discovery_topic), type=dict[str, object])
            self.assertEqual(discovery.get("unit_of_measurement"), "W")
            self.assertEqual(discovery.get("unique_id"), "attic_power_draw")
            self.assertEqual(discovery.get("availability_topic"), "erv/attic/availability")
            self.assertEqual(
                discovery.get("device"),
                {"identifiers": ["attic"], "name": "Attic ERV", "manufacturer": "Broan", "model": "B160E75RS"},
            )
            for topic in (number_topic, *probe_topics):
                self.assertEqual(next_payload(topic), b"")

            corrupt = reading(0x12, "2350", 999)[:-1] + b"\x02"
            good = bytes.fromhex("01 12 10 01 08 21 23 50 04 17 39 96 42 15 04")
            negative = reading(0x12, "2350", -1)
            incomplete = packet(0x12, 0x10, reading(0x12, "2350", 88)[5:-2] + b"\x05\x10")
            os.write(master, corrupt + incomplete + negative + good)
            self.assertEqual(next_payload("erv/attic/power_draw"), b"75.11")

            subscribed.clear()
            client.subscribe([(topic, 1) for topic in (*probe_topics, number_topic)])
            self.assertTrue(subscribed.wait(5), "MQTT resubscription did not complete")
            barrier_topic = "test/retained_check"
            client.publish(barrier_topic, b"done", qos=1)
            while True:
                topic, _ = messages.get(timeout=max(0, deadline - time.monotonic()))
                if topic == barrier_topic:
                    break
                self.assertNotIn(topic, (*probe_topics, number_topic), "Broker replayed stale probe discovery")


def stop_process(process: subprocess.Popen[bytes]) -> None:
    process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


class PollingScenarioTest(unittest.TestCase):
    def test_poll_continues_after_missed_exhaust_reply_and_publishes_other_values(self) -> None:
        self.assertEqual(
            self.run_poll(stall=False),
            {
                monitor.Register.SUPPLY_AIRFLOW: 70.0,
                monitor.Register.EXHAUST_AIRFLOW: 55.0,
                monitor.Register.SUPPLY_FAN_SPEED: 1800.0,
                monitor.Register.POWER: 45.0,
            },
        )

    def test_poll_stops_transmitting_when_touchscreen_does_not_resume(self) -> None:
        self.assertIsNone(self.run_poll(stall=True))

    def test_poll_retries_first_missed_register_after_other_reads(self) -> None:
        sample = self.run_poll(stall=False, retry_value=2142.0)
        assert sample is not None
        self.assertEqual(set(sample), set(monitor.PROBE_ORDER))
        self.assertEqual(sample[monitor.Register.EXHAUST_FAN_SPEED], 2142.0)

    def run_poll(self, *, stall: bool, retry_value: float | None = None) -> monitor.Measurements | None:
        refresh = monitor.MeasurementRefresh({}, None)
        mode_request = packet(0x10, 0x12, bytes.fromhex("20 07 20"))
        medium = packet(0x12, 0x10, bytes.fromhex("21 07 20 04 04 00 00 00"))

        def observe(data: bytes, now: float) -> None:
            for frame in monitor.extract_frames(bytearray(data)):
                refresh.observe_frame(frame, now, monitor.decode_readings(frame))

        def touchscreen_exchanges(now: float, count: int) -> None:
            for index in range(count):
                observe(mode_request, now + index * 0.02)
                observe(medium, now + index * 0.02 + 0.01)

        def handoff(now: float) -> None:
            observe(packet(0x10, 0x12, b"\x04"), now)
            observe(packet(0x12, 0x10, b"\x05"), now + 0.001)

        touchscreen_exchanges(9.8, 3)
        refresh.request_refresh(10)
        result = None
        transport, bus = socket.socketpair()
        with transport, bus:
            bus.settimeout(0.2)
            fd = transport.fileno()
            for index, (register, value) in enumerate(
                (
                    ("0510", 70.0),
                    ("0610", 55.0),
                    ("0310", 1800.0),
                    ("0410", None),
                    ("2350", 45.0),
                    ("0410", retry_value),
                )
            ):
                now = 10.1 + index * 0.7
                handoff(now)
                refresh.advance_refresh(fd, now + 0.007, bytearray())
                self.assertEqual(bus.recv(64), packet(0x10, 0x13, bytes.fromhex(f"20 {register}")))
                if value is not None:
                    observe(reading(0x13, register, value), now + 0.04)
                if stall:
                    self.assertIsNone(refresh.advance_refresh(fd, now + 3.1, bytearray()))
                    touchscreen_exchanges(80, 3)
                    refresh.request_refresh(80.1)
                    handoff(80.2)
                    self.assertIsNone(refresh.advance_refresh(fd, 80.207, bytearray()))
                    bus.setblocking(False)
                    with self.assertRaises(BlockingIOError):
                        bus.recv(64)
                    self.assertEqual(refresh.status, "Locked: touchscreen did not recover")
                    return None
                touchscreen_exchanges(now + 0.07, 2)
                self.assertIsNone(refresh.advance_refresh(fd, now + 0.53, bytearray()))
                handoff(now + 0.54)
                self.assertIsNone(refresh.advance_refresh(fd, now + 0.547, bytearray()))
                touchscreen_exchanges(now + 0.56, 1)
                result = refresh.advance_refresh(fd, now + 0.58, bytearray())
                if index < 5:
                    self.assertIsNone(result)
        self.assertEqual(
            refresh.status, "Refreshed" if retry_value is not None else "Partial refresh; supply pair complete"
        )
        return result


MED_WRITE = bytes.fromhex("40 06 22 04 00 00 8c 42 08 22 04 00 00 5c 42")


class TargetWriteTest(unittest.TestCase):
    """Drive target requests against a simulated ERV that shares the bus with the touchscreen."""

    @override
    def setUp(self) -> None:
        self.refresh = monitor.MeasurementRefresh({}, monitor.TargetSettings(35, 106))
        self.registers: dict[str, float] = {
            "0a50": 35,
            "0b50": 35,
            "0622": 63.4,
            "0822": 63.4,
            "0e50": 106,
            "0f50": 106,
        }
        self.writes: list[bytes] = []
        self.now = 10.0
        self.accept_writes = self.acknowledge = True
        self.unreadable: set[str] = set()
        self.write_makes_unreadable: str | None = None
        self.ignore_medium_writes = self.silent_after_write = False
        self.stall_before_write = 0.0
        self.touchscreen_write_during: int | None = None

    def observe(self, data: bytes) -> None:
        for frame in monitor.extract_frames(bytearray(data)):
            self.refresh.observe_frame(frame, self.now, monitor.decode_readings(frame))

    def exchange(self) -> None:
        self.now += 0.02
        self.observe(packet(0x10, 0x12, bytes.fromhex("20 07 20")))
        self.observe(packet(0x12, 0x10, bytes.fromhex("21 07 20 04 04 00 00 00")))

    def answer(self, request: bytes) -> None:
        payload = request[5:-2]
        self.assertEqual(request, packet(0x10, 0x13, payload))
        if payload[0] == 0x20:
            register = payload[1:].hex()
            if register not in self.unreadable:
                self.observe(reading(0x13, register, self.registers[register]))
            return
        self.writes.append(payload)
        if self.write_makes_unreadable is not None:
            self.unreadable.add(self.write_makes_unreadable)
        if self.accept_writes and not (self.ignore_medium_writes and payload[1:3].hex() == "0622"):
            for offset in (1, 8):
                (value,) = struct.unpack("<f", payload[offset + 3 : offset + 7])
                self.registers[payload[offset : offset + 2].hex()] = value
            if payload[1:3].hex() == "0e50":
                # The B160E75RS does this on its own after a MAX write.
                for low, medium, high in (("0a50", "0622", "0e50"), ("0b50", "0822", "0f50")):
                    self.registers[medium] = self.registers[low] + 0.4 * (self.registers[high] - self.registers[low])
        if self.acknowledge:
            self.observe(packet(0x13, 0x10, b"\x41" + payload[8:10] + payload[1:3]))

    def run_request(self, changes: dict[monitor.Register, float], delay: float = 0.0055) -> monitor.Measurements | None:
        for _ in range(3):
            self.exchange()
        self.refresh.commands.update(changes)
        self.refresh.next_target_read = self.now
        self.refresh.request_targets(self.now)
        transport, bus = socket.socketpair()
        with transport, bus:
            bus.setblocking(False)
            requests = 0
            for _ in range(2000):
                if not self.refresh.pending:
                    return None
                if self.refresh.writes and self.stall_before_write:
                    self.now += self.stall_before_write
                    self.stall_before_write = 0.0
                    self.exchange()
                self.observe(packet(0x10, 0x12, b"\x04"))
                self.observe(packet(0x12, 0x10, b"\x05"))
                self.now += delay
                result = self.refresh.advance_refresh(transport.fileno(), self.now, bytearray())
                if result is not None:
                    return result
                try:
                    request = bus.recv(64)
                except BlockingIOError:
                    pass
                else:
                    requests += 1
                    if requests == self.touchscreen_write_during:
                        self.observe(packet(0x10, 0x12, MED_WRITE))
                    self.answer(request)
                if self.silent_after_write and self.writes:
                    self.now += monitor.RECOVERY_TIMEOUT
                    return self.refresh.advance_refresh(transport.fileno(), self.now, bytearray())
                self.exchange()
        self.fail("Target request did not finish")

    def test_change_matches_captured_touchscreen_write_and_is_confirmed(self) -> None:
        result = self.run_request({monitor.Register.MED_SUPPLY_TARGET: 70.0, monitor.Register.MED_EXHAUST_TARGET: 55.0})
        self.assertEqual(self.writes, [MED_WRITE])
        assert result is not None
        self.assertEqual([result[register] for register in monitor.TARGETS], [35, 35, 70, 55, 106, 106])
        self.assertEqual(self.refresh.status, "Targets confirmed")

    def test_max_change_keeps_the_other_side_and_restores_medium(self) -> None:
        self.registers.update({"0622": 70, "0822": 55})
        self.run_request({monitor.Register.MAX_EXHAUST_TARGET: 90.0})
        self.assertEqual((self.registers["0e50"], self.registers["0f50"]), (106, 90))
        self.assertEqual((self.registers["0622"], self.registers["0822"]), (70, 55))
        self.assertEqual(self.writes[1:], [MED_WRITE])
        self.assertEqual(self.refresh.status, "Targets confirmed")

    def test_read_only_and_already_set_requests_do_not_write(self) -> None:
        result = self.run_request({})
        assert result is not None
        self.assertEqual(set(result), set(monitor.TARGETS))
        self.run_request({monitor.Register.MAX_SUPPLY_TARGET: 106.0})
        self.assertEqual(self.refresh.status, "Targets already set")
        self.assertEqual(self.writes, [])

    def test_out_of_order_target_is_not_written(self) -> None:
        self.run_request({monitor.Register.MIN_SUPPLY_TARGET: 80.0})
        self.assertEqual(self.refresh.status, "Targets not changed; keep MIN <= MED <= MAX")
        self.assertEqual(self.writes, [])

    def test_incomplete_current_values_prevent_a_write(self) -> None:
        self.unreadable = {"0f50"}
        self.run_request({monitor.Register.MED_EXHAUST_TARGET: 55.0})
        self.assertEqual(self.refresh.status, "Targets not changed; current values incomplete")
        self.assertEqual(self.writes, [])

    def test_ignored_write_is_reported_and_not_repeated(self) -> None:
        self.accept_writes = False
        result = self.run_request({monitor.Register.MED_EXHAUST_TARGET: 55.0})
        assert result is not None
        self.assertEqual(result[monitor.Register.MED_EXHAUST_TARGET], 63.4)
        self.assertEqual(self.refresh.status, "Targets differ from the requested values")
        self.assertEqual(len(self.writes), 1)

    def test_lost_acknowledgement_is_settled_by_the_read_back(self) -> None:
        self.acknowledge = False
        self.run_request({monitor.Register.MED_EXHAUST_TARGET: 55.0})
        self.assertEqual(self.refresh.status, "Targets confirmed")
        self.assertEqual(len(self.writes), 1)

    def test_touchscreen_change_cancels_the_request(self) -> None:
        self.touchscreen_write_during = 3
        self.assertIsNone(self.run_request({monitor.Register.MED_EXHAUST_TARGET: 60.0}))
        self.assertEqual(self.refresh.status, "Targets changed on touchscreen; request canceled")
        self.assertEqual(self.writes, [])

    def test_unconfirmed_value_is_not_reported(self) -> None:
        self.write_makes_unreadable = "0f50"
        result = self.run_request({monitor.Register.MAX_EXHAUST_TARGET: 90.0})
        assert result is not None
        self.assertNotIn(monitor.Register.MAX_EXHAUST_TARGET, result)
        self.assertEqual(self.refresh.status, "Targets written; not confirmed")
        self.assertLessEqual(self.refresh.next_target_read, self.now + monitor.TARGET_REREAD_DELAY)

    def test_medium_is_restored_when_max_is_written_near_the_deadline(self) -> None:
        self.registers.update({"0622": 70, "0822": 55})
        self.stall_before_write = monitor.REFRESH_TIMEOUT - 0.5
        self.run_request({monitor.Register.MAX_EXHAUST_TARGET: 90.0})
        self.assertEqual((self.registers["0622"], self.registers["0822"]), (70, 55))
        self.assertEqual(self.refresh.status, "Targets confirmed")

    def test_copied_value_outside_the_limits_is_not_written(self) -> None:
        self.registers.update({"0b50": 30, "0822": 32})
        self.run_request({monitor.Register.MED_SUPPLY_TARGET: 70.0})
        self.assertEqual(self.refresh.status, "Targets not changed; MED exhaust target 32.0 is outside 35-106 CFM")
        self.assertEqual(self.writes, [])

    def test_write_is_not_sent_late_in_the_handoff(self) -> None:
        result = self.run_request({monitor.Register.MED_EXHAUST_TARGET: 55.0}, delay=0.007)
        self.assertEqual(self.refresh.status, "No eligible handoff for a target write")
        self.assertEqual(self.writes, [])
        assert result is not None
        self.assertEqual(set(result), set(monitor.TARGETS))

    def test_ignored_medium_restore_is_reported(self) -> None:
        self.registers.update({"0622": 70, "0822": 55})
        self.ignore_medium_writes = True
        self.run_request({monitor.Register.MAX_EXHAUST_TARGET: 90.0})
        self.assertEqual(self.refresh.status, "Targets differ from the requested values; MED may be reset")

    def test_lost_touchscreen_after_max_write_reports_medium(self) -> None:
        self.silent_after_write = True
        self.assertIsNone(self.run_request({monitor.Register.MAX_EXHAUST_TARGET: 90.0}))
        self.assertTrue(self.refresh.locked)
        self.assertEqual(self.refresh.status, "Locked: touchscreen did not recover; MED may be reset")


class TargetCommandTest(unittest.TestCase):
    def test_only_known_targets_within_limits_are_accepted(self) -> None:
        device = monitor.DeviceSettings("attic", "Attic ERV", "Broan", "B160E75RS")
        limits = monitor.TargetSettings(35, 106)
        topic = "erv/attic/set_target/"
        self.assertEqual(
            monitor.parse_target_command(device, limits, topic + "med_exhaust_target", b"55"),
            (monitor.Register.MED_EXHAUST_TARGET, 55.0),
        )
        for key, payload in (
            ("med_exhaust_target", b"34"),
            ("med_exhaust_target", b"107"),
            ("med_exhaust_target", b"nan"),
            ("med_exhaust_target", b""),
            ("power_draw", b"55"),
        ):
            with self.subTest(key=key, payload=payload), self.assertRaises(ValueError):
                monitor.parse_target_command(device, limits, topic + key, payload)


class TargetDiscoveryTest(unittest.TestCase):
    def test_each_target_has_either_a_sensor_or_a_control(self) -> None:
        device = monitor.DeviceSettings("attic", "Attic ERV", "Broan", "B160E75RS")
        for limits in (None, monitor.TargetSettings(35, 106)):
            client = RecordingClient()
            with patch.object(client, "subscribe"):
                monitor.publish_discovery(client, device, mqtt.ReasonCode(mqtt.PacketTypes.CONNACK), 60, True, limits)
            published = dict(client.published)
            for key in monitor.TARGET_BY_KEY:
                with self.subTest(key=key, writable=limits is not None):
                    sensor = published[f"homeassistant/sensor/attic/{key}/config"]
                    number = published[f"homeassistant/number/attic/{key}/config"]
                    shown, removed = (sensor, number) if limits is None else (number, sensor)
                    self.assertEqual(removed, str(b""))
                    self.assertIn("last_reported_at", shown)


class LoopStopped(Exception):
    """The simulated clock reached the end of the scenario."""


class RecordingClient(mqtt.Client):
    def __init__(self) -> None:
        super().__init__(mqtt.CallbackAPIVersion.VERSION2)
        self.online = True
        self.published: list[tuple[str, str]] = []
        self.on_publish_call: Callable[[], None] = lambda: None

    @override
    def is_connected(self) -> bool:
        return self.online

    @override
    def publish(
        self,
        topic: str,
        payload: mqtt.PayloadType = None,
        qos: int = 0,
        retain: bool = False,
        properties: mqtt.Properties | None = None,
    ) -> mqtt.MQTTMessageInfo:
        self.on_publish_call()
        self.published.append((topic, str(payload)))
        return mqtt.MQTTMessageInfo(len(self.published))


class BridgeLoopTest(unittest.TestCase):
    """Run the bridge loop with a simulated clock, touchscreen and ERV."""

    CYCLE = 0.06

    @override
    def setUp(self) -> None:
        self.now = 100.0
        self.start = self.now
        self.end = self.now
        self.client = RecordingClient()
        self.commands: dict[monitor.Register, float] = {}
        self.requests: queue.Queue[bool] = queue.Queue(maxsize=1)
        self.connected = threading.Event()
        self.connected.set()
        self.registers: dict[str, float] = {
            **{"0a50": 35, "0b50": 35, "0622": 70, "0822": 55, "0e50": 106, "0f50": 106},
            **{"0510": 70, "0610": 55, "0310": 1800, "0410": 2100, "2350": 45},
        }
        self.events: list[tuple[float, bytes]] = []
        self.next_cycle = self.now
        self.actions: list[tuple[float, Callable[[], None]]] = []
        self.sent: list[tuple[float, bytes]] = []
        self.handoffs: list[float] = []
        self.unreadable = ""

    def add_cycle(self) -> None:
        exchange = packet(0x10, 0x12, bytes.fromhex("20 07 20")) + packet(
            0x12, 0x10, bytes.fromhex("21 07 20 04 04 00 00 00")
        )
        self.events += [(self.next_cycle, exchange), (self.next_cycle + 0.01, exchange)]
        # Telemetry in the same chunk makes the bridge publish before it uses the handoff.
        handoff = reading(0x12, "01e0", 10) + packet(0x10, 0x12, b"\x04") + packet(0x12, 0x10, b"\x05")
        self.events.append((self.next_cycle + 0.02, handoff))
        self.handoffs.append(self.next_cycle + 0.02 - self.start)
        self.next_cycle += self.CYCLE

    def fake_select(
        self, _read: Sequence[int], _write: Sequence[int], _error: Sequence[int], timeout: float
    ) -> tuple[list[int], list[int], list[int]]:
        while self.actions and self.actions[0][0] <= self.now - self.start:
            self.actions.pop(0)[1]()
        if self.now >= self.end:
            raise LoopStopped
        while self.next_cycle <= self.now + timeout:
            self.add_cycle()
        self.events.sort(key=lambda event: event[0])
        if self.events and self.events[0][0] <= self.now + timeout:
            self.now = max(self.now, self.events[0][0])
            return [0], [], []
        # A real clock always moves between calls.
        self.now += max(timeout, 0.0001)
        return [], [], []

    def fake_read(self, _fd: int, _size: int) -> bytes:
        ready = [data for when, data in self.events if when <= self.now]
        self.events = [event for event in self.events if event[0] > self.now]
        return b"".join(ready)

    def fake_write(self, _fd: int, data: bytes) -> int:
        payload = data[5:-2]
        self.sent.append((self.now - self.start, payload))
        if payload[0] == 0x20:
            register = payload[1:].hex()
            if register == self.unreadable:
                return len(data)
            answer = reading(0x13, register, self.registers[register])
        else:
            for offset in (1, 8):
                (value,) = struct.unpack("<f", payload[offset + 3 : offset + 7])
                self.registers[payload[offset : offset + 2].hex()] = value
            answer = packet(0x13, 0x10, b"\x41" + payload[8:10] + payload[1:3])
        self.events.append((self.now + 0.01, answer))
        return len(data)

    def run_loop(self, seconds: float, *, poll_interval: int = 0, writable: bool = True) -> None:
        self.end = self.start + seconds
        device = monitor.DeviceSettings("attic", "Attic ERV", "Broan", "B160E75RS")
        limits = monitor.TargetSettings(35, 106) if writable else None
        with (
            patch.object(monitor, "time", SimpleNamespace(monotonic=lambda: self.now)),
            patch.object(monitor, "select", SimpleNamespace(select=self.fake_select)),
            patch.object(monitor, "os", SimpleNamespace(read=self.fake_read, write=self.fake_write)),
            self.assertRaises(LoopStopped),
        ):
            monitor.run_bridge(
                self.client, 0, device, True, poll_interval, self.requests, self.connected, self.commands, limits
            )

    def times_read(self, register: monitor.Register) -> list[float]:
        return [when for when, payload in self.sent if payload == b"\x20" + bytes.fromhex(register)]

    def target_writes(self) -> list[bytes]:
        return [payload for _, payload in self.sent if payload[0] == 0x40]

    def test_target_commands_do_not_hold_back_measurements(self) -> None:
        def command(second: int) -> Callable[[], None]:
            return lambda: self.commands.update({monitor.Register.MED_EXHAUST_TARGET: 50.0 + second % 2})

        self.actions = [(float(second), command(second)) for second in range(3, 200)]
        self.run_loop(200, poll_interval=60)
        polls = self.times_read(monitor.Register.POWER)
        self.assertGreaterEqual(len(polls), 3)
        self.assertLess(max(after - before for before, after in zip(polls, polls[1:], strict=False)), 75)

    def test_button_press_during_a_target_request_is_kept(self) -> None:
        self.actions = [
            (3.0, lambda: self.commands.update({monitor.Register.MED_EXHAUST_TARGET: 50.0})),
            (3.3, lambda: self.requests.put(True)),
        ]
        self.run_loop(15)
        self.assertEqual(len(self.times_read(monitor.Register.POWER)), 1)
        self.assertEqual(len(self.target_writes()), 1)

    def test_touchscreen_change_discards_waiting_commands_and_is_read_soon(self) -> None:
        def touchscreen_write() -> None:
            self.registers.update({"0622": 70, "0822": 55})
            self.events.append((self.now, packet(0x10, 0x12, MED_WRITE)))

        self.actions = [
            (3.0, lambda: self.commands.update({monitor.Register.MED_EXHAUST_TARGET: 59.0})),
            (3.2, lambda: self.commands.update({monitor.Register.MAX_EXHAUST_TARGET: 90.0})),
            (3.3, touchscreen_write),
        ]
        self.run_loop(45)
        self.assertEqual(self.target_writes(), [])
        self.assertTrue(any(3.3 < when < 40 for when in self.times_read(monitor.Register.MAX_EXHAUST_TARGET)))

    def test_touchscreen_change_does_not_start_target_reads_when_not_writable(self) -> None:
        self.actions = [(3.0, lambda: self.events.append((self.now, packet(0x10, 0x12, MED_WRITE))))]
        self.run_loop(700, writable=False)
        self.assertEqual(self.sent, [])

    def test_value_confirmed_while_mqtt_is_down_is_published_after_reconnect(self) -> None:
        def go_offline() -> None:
            self.client.online = False

        def go_online() -> None:
            self.client.online = True
            self.connected.set()

        self.actions = [
            (3.0, lambda: self.commands.update({monitor.Register.MED_EXHAUST_TARGET: 59.0})),
            (3.2, go_offline),
            (10.0, go_online),
        ]
        self.run_loop(50)
        self.assertEqual(self.registers["0822"], 59)
        values = [payload for topic, payload in self.client.published if topic.endswith("/med_exhaust_target")]
        self.assertIn('"value": 59.0', values[-1])

    def test_targets_are_read_every_ten_minutes(self) -> None:
        self.run_loop(1300)
        self.assertEqual(len(self.times_read(monitor.Register.MAX_EXHAUST_TARGET)), 3)

    def test_slow_publish_does_not_move_the_handoff_window(self) -> None:
        def slow_publish() -> None:
            self.now += 0.005

        self.client.on_publish_call = slow_publish
        self.run_loop(120, poll_interval=60)
        self.assertGreater(len(self.sent), 5)
        for when, _ in self.sent:
            age = when - max(handoff for handoff in self.handoffs if handoff <= when)
            self.assertLessEqual(age, monitor.HANDOFF_MAX_AGE + 0.0001)

    def test_disconnect_discards_waiting_command_and_keeps_button_press(self) -> None:
        def go_offline() -> None:
            self.client.online = False

        def go_online() -> None:
            self.client.online = True
            self.connected.set()

        self.actions = [
            (3.0, lambda: self.commands.update({monitor.Register.MED_EXHAUST_TARGET: 59.0})),
            (3.2, lambda: self.commands.update({monitor.Register.MAX_EXHAUST_TARGET: 90.0})),
            (3.2, lambda: self.requests.put(True)),
            (3.3, go_offline),
            (20.0, go_online),
        ]
        self.run_loop(60)
        self.assertEqual((self.registers["0822"], self.registers["0f50"]), (59, 106))
        self.assertEqual(len(self.times_read(monitor.Register.POWER)), 1)

    def test_unreadable_register_does_not_speed_up_target_reads(self) -> None:
        self.unreadable = "0f50"
        self.run_loop(620)
        self.assertEqual(len(self.times_read(monitor.Register.MIN_SUPPLY_TARGET)), 1)
