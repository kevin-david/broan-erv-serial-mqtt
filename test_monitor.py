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


MED_WRITE = bytes.fromhex("40 06 22 04 00 00 8c 42 08 22 04 00 00 5c 42")
ALWAYS = 1000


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
            mode = published["homeassistant/select/attic/mode/config"]
            if limits is None:
                self.assertEqual(mode, str(b""))
            else:
                self.assertEqual(msgspec.json.decode(mode)["options"], ["MIN", "MED", "MAX"])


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
        self.commands: dict[monitor.Register, int] = {}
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
        self.lost_replies: dict[str, int] = {}
        self.ignored_writes: set[str] = set()
        self.on_sent: Callable[[bytes], None] = lambda _payload: None
        self.silent_until = self.no_handoff_until = 0.0
        self.oversleep = 0.0
        self.slow_call = ""
        self.calls = 0
        self.mode = 4
        self.base_mode = 11

    def spend_time(self, call: str) -> None:
        """Delay every fourth call of one kind."""
        if call == self.slow_call:
            self.calls += 1
            if self.calls % 4 == 0:
                self.now += 0.004

    def add_cycle(self) -> None:
        if self.next_cycle < self.silent_until:
            self.next_cycle += self.CYCLE
            return
        exchange = packet(0x10, 0x12, bytes.fromhex("20 07 20")) + packet(
            0x12, 0x10, bytes.fromhex("21 07 20 04") + bytes((self.mode, 0, 0, 0))
        )
        base_mode = packet(0x12, 0x10, bytes.fromhex("21 02 20 04") + bytes((self.base_mode, 0, 0, 0)))
        self.events += [(self.next_cycle, exchange), (self.next_cycle + 0.01, exchange)]
        if self.next_cycle < self.no_handoff_until:
            self.next_cycle += self.CYCLE
            return
        # Telemetry in the same chunk makes the bridge publish before it uses the handoff.
        handoff = reading(0x12, "01e0", 10) + base_mode + packet(0x10, 0x12, b"\x04") + packet(0x12, 0x10, b"\x05")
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
        # Only a real wait can wake up late.
        self.now += timeout + self.oversleep if timeout else 0.0001
        if not timeout:
            self.spend_time("bus check")
        return [], [], []

    def fake_read(self, _fd: int, _size: int) -> bytes:
        self.spend_time("read")
        ready = [data for when, data in self.events if when <= self.now]
        self.events = [event for event in self.events if event[0] > self.now]
        return b"".join(ready)

    def fake_write(self, _fd: int, data: bytes) -> int:
        payload = data[5:-2]
        self.assertEqual(data, packet(0x10, 0x13, payload))
        self.sent.append((self.now - self.start, payload))
        self.on_sent(payload)
        register = payload[1:3].hex()
        if payload[0] == 0x20:
            answer = reading(0x13, register, self.registers[register])
        elif register == "0020":
            if register not in self.ignored_writes:
                self.base_mode = payload[4]
            answer = packet(0x13, 0x10, bytes.fromhex("41 00 20"))
        else:
            if register not in self.ignored_writes:
                self.apply_write(payload)
            answer = packet(0x13, 0x10, b"\x41" + payload[8:10] + payload[1:3])
        if self.lost_replies.get(register, 0) > 0:
            self.lost_replies[register] -= 1
            return len(data)
        self.events.append((self.now + 0.01, answer))
        return len(data)

    def apply_write(self, payload: bytes) -> None:
        for offset in (1, 8):
            (value,) = struct.unpack("<f", payload[offset + 3 : offset + 7])
            self.registers[payload[offset : offset + 2].hex()] = value
        if payload[1:3].hex() == "0e50":
            # The B160E75RS resets MED by itself after a MAX write.
            for low, medium, high in (("0a50", "0622", "0e50"), ("0b50", "0822", "0f50")):
                self.registers[medium] = self.registers[low] + 0.4 * (self.registers[high] - self.registers[low])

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

    def published(self, name: str) -> list[str]:
        return [payload for topic, payload in self.client.published if topic.endswith(f"/{name}")]

    def reported_target(self, key: str) -> object:
        """Return the value that Home Assistant shows for a target."""
        return msgspec.json.decode(self.published(key)[-1], type=dict[str, object])["value"]

    def command(self, **targets: str) -> Callable[[], None]:
        def send() -> None:
            for key, payload in targets.items():
                self.queue_command(f"set_target/{key}", payload)

        return send

    def set_mode(self, mode: str) -> Callable[[], None]:
        return lambda: self.queue_command("set_mode", mode)

    def queue_command(self, topic: str, payload: str) -> None:
        device = monitor.DeviceSettings("attic", "Attic ERV", "Broan", "B160E75RS")
        limits = monitor.TargetSettings(35, 106)
        monitor.queue_command(self.commands, device, limits, f"erv/attic/{topic}", payload.encode())

    def go_offline(self) -> None:
        self.client.online = False

    def go_online(self) -> None:
        self.client.online = True

    def test_med_change_matches_touchscreen_write_and_is_reported(self) -> None:
        for lost_acknowledgement in (0, 1):
            with self.subTest(lost_acknowledgement=lost_acknowledgement):
                self.setUp()
                self.registers.update({"0622": 63.4, "0822": 63.4})
                self.on_sent = lambda payload, lost=lost_acknowledgement: (
                    self.lost_replies.update({"0622": lost}) if payload[0] == 0x40 else None
                )
                self.actions = [(3.0, self.command(med_supply_target="70", med_exhaust_target="55"))]
                self.run_loop(10)
                self.assertEqual(self.target_writes(), [MED_WRITE])
                self.assertEqual(
                    [self.reported_target(key) for key in monitor.TARGET_BY_KEY], [35, 35, 70, 55, 106, 106]
                )
                self.assertEqual(self.published("probe_status")[-1], "Change confirmed")

    def test_mode_change_is_written_once_and_reported(self) -> None:
        for mode, code, ignored, lost, reported, status in (
            ("MIN", "09", False, 0, ["MED", "MIN"], "Mode change accepted"),
            ("MAX", "0a", False, 0, ["MED", "MAX"], "Mode change accepted"),
            ("MIN", "09", True, 0, ["MED"], "Mode change accepted"),
            ("MIN", "09", False, 1, ["MED", "MIN"], "Mode change not acknowledged"),
        ):
            with self.subTest(mode=mode, ignored=ignored, lost=lost):
                self.setUp()
                self.ignored_writes = {"0020"} if ignored else set()
                self.lost_replies = {"0020": lost}
                self.actions = [(3.0, self.set_mode(mode))]
                self.run_loop(9)
                self.assertEqual([payload for _, payload in self.sent], [bytes.fromhex(f"40 00 20 01 {code}")])
                self.assertEqual(self.published("base_mode"), reported)
                self.assertEqual(self.published("probe_status")[-1], status)
        for mode in ("Standby", "", "min"):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                self.set_mode(mode)()

    def test_newer_mode_choice_wins(self) -> None:
        def touchscreen_mode() -> None:
            self.base_mode = 10
            self.events.append((self.now, packet(0x10, 0x12, bytes.fromhex("40 00 20 01 0a"))))

        for delay, writes in ((0.001, 0), (0.2, 1)):
            with self.subTest(delay=delay):
                self.setUp()
                self.actions = [(3.0, self.set_mode("MIN")), (3.0 + delay, touchscreen_mode)]
                self.run_loop(9)
                self.assertEqual(len(self.target_writes()), writes)
                self.assertEqual(self.published("base_mode")[-1], "MAX")

    def test_mode_change_does_not_start_an_idle_erv(self) -> None:
        self.mode = 0
        self.actions = [(3.0, self.set_mode("MED"))]
        self.run_loop(20)
        self.assertEqual(self.sent, [])

    def test_touchscreen_mode_wins_but_med_is_still_restored(self) -> None:
        def touchscreen_mode() -> None:
            self.base_mode = 10
            self.events.append((self.now, packet(0x10, 0x12, bytes.fromhex("40 00 20 01 0a"))))

        def touch_after_max_write(payload: bytes) -> None:
            if payload[1:3].hex() == "0e50" and payload[0] == 0x40:
                self.set_mode("MIN")()
                self.actions.append((self.now - self.start + 0.03, touchscreen_mode))

        self.on_sent = touch_after_max_write
        self.actions = [(3.0, self.command(max_exhaust_target="90"))]
        self.run_loop(20)
        self.assertEqual(self.base_mode, 10)
        self.assertEqual((self.registers["0622"], self.registers["0822"]), (70, 55))

    def test_max_change_keeps_med(self) -> None:
        def block_handoffs_before_write(_payload: bytes) -> None:
            if len(self.sent) == len(monitor.TARGETS):
                self.no_handoff_until = self.now + monitor.REFRESH_TIMEOUT

        for on_sent in (self.on_sent, block_handoffs_before_write):
            with self.subTest(on_sent=on_sent):
                self.setUp()
                self.on_sent = on_sent
                self.actions = [(3.0, self.command(max_exhaust_target="90"))]
                self.run_loop(20)
                self.assertEqual([self.registers[key] for key in ("0622", "0822", "0e50", "0f50")], [70, 55, 106, 90])
                self.assertEqual(self.reported_target("med_exhaust_target"), 55)
                self.assertEqual(self.published("probe_status")[-1], "Change confirmed")

    def test_min_change_writes_only_min(self) -> None:
        self.actions = [(3.0, self.command(min_supply_target="36"))]
        self.run_loop(10)
        self.assertEqual(self.target_writes(), [bytes.fromhex("40 0a 50 04 00 00 10 42 0b 50 04 00 00 0c 42")])
        self.assertEqual([self.reported_target(key) for key in monitor.TARGET_BY_KEY], [36, 35, 70, 55, 106, 106])
        self.assertEqual(self.published("probe_status")[-1], "Change confirmed")

    def test_unsafe_changes_are_not_written(self) -> None:
        scenarios: tuple[tuple[str, dict[str, str], dict[str, float], dict[str, int]], ...] = (
            ("MIN above MED", {"min_supply_target": "80"}, {}, {}),
            ("current value not readable", {"med_exhaust_target": "60"}, {}, {"0f50": ALWAYS}),
            ("other side outside limits", {"med_supply_target": "80"}, {"0b50": 30, "0822": 32}, {}),
            ("already set", {"max_supply_target": "106"}, {}, {}),
        )
        for name, targets, registers, lost_replies in scenarios:
            with self.subTest(name):
                self.setUp()
                self.registers.update(registers)
                self.lost_replies = lost_replies
                self.actions = [(3.0, self.command(**targets))]
                self.run_loop(10)
                self.assertGreaterEqual(len(self.sent), len(monitor.TARGETS))
                self.assertEqual(self.target_writes(), [])
        for payload in ("34", "107", "55.5", ""):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                self.command(med_exhaust_target=payload)()
        with self.assertRaises(ValueError):
            self.command(power_draw="55")()

    def test_idle_erv_gets_no_new_change_but_med_is_restored(self) -> None:
        def go_idle_at(request: int) -> Callable[[bytes], None]:
            def go_idle(_payload: bytes) -> None:
                if len(self.sent) == request:
                    self.mode = 0

            return go_idle

        reads = len(monitor.TARGETS)
        for target, cfm, request, writes in (
            ("min_supply_target", "36", reads - 1, 0),
            ("max_exhaust_target", "90", reads - 1, 0),
            ("max_exhaust_target", "90", reads + 1, 2),
        ):
            with self.subTest(target=target, idle_at_request=request):
                self.setUp()
                self.on_sent = go_idle_at(request)
                self.actions = [(3.0, self.command(**{target: cfm}))]
                self.run_loop(20)
                self.assertEqual(len(self.target_writes()), writes)
                self.assertEqual((self.registers["0622"], self.registers["0822"]), (70, 55))

    def test_failed_med_restore_is_reported_and_not_repeated(self) -> None:
        self.ignored_writes = {"0622"}
        self.actions = [(3.0, self.command(max_exhaust_target="90"))]
        self.run_loop(100)
        self.assertEqual(len(self.target_writes()), 2)
        self.assertAlmostEqual(float(str(self.reported_target("med_exhaust_target"))), 57)
        self.assertIn("MED not verified", self.published("probe_status")[-1])

    def test_reset_of_a_target_that_was_not_written_is_reported(self) -> None:
        def reset_min(payload: bytes) -> None:
            if payload[0] == 0x40:
                self.registers["0b50"] = 40

        self.on_sent = reset_min
        self.actions = [(3.0, self.command(med_exhaust_target="60"))]
        self.run_loop(10)
        self.assertEqual(self.reported_target("min_exhaust_target"), 40)
        self.assertEqual(self.published("probe_status")[-1], "Values differ from the request")

    def test_unconfirmed_target_is_not_reported_until_it_is_read_again(self) -> None:
        def lose_read_back(payload: bytes) -> None:
            if payload[0] == 0x40:
                self.lost_replies = {"0822": 2}

        reports_before_reread: list[str] = []
        self.on_sent = lose_read_back
        # The first scheduled read, at 30 seconds, must not stand in for the read after the write.
        self.actions = [
            (40.0, self.command(med_exhaust_target="60")),
            (50.0, lambda: reports_before_reread.extend(self.published("med_exhaust_target"))),
        ]
        self.run_loop(85)
        self.assertEqual([msgspec.json.decode(report)["value"] for report in reports_before_reread], [55])
        self.assertEqual(self.reported_target("med_exhaust_target"), 60)

    def test_write_that_would_start_late_is_dropped(self) -> None:
        self.oversleep = 0.0015
        self.actions = [(3.0, self.command(med_exhaust_target="60"))]
        self.run_loop(45)
        self.assertEqual(self.target_writes(), [])
        self.assertEqual([self.reported_target(key) for key in monitor.TARGET_BY_KEY], [35, 35, 70, 55, 106, 106])
        self.assertIn("No eligible handoff for a write; MED not verified", self.published("probe_status"))

    def test_bridge_stops_transmitting_when_the_touchscreen_does_not_recover(self) -> None:
        def silence_touchscreen(payload: bytes) -> None:
            if payload[0] == 0x40:
                self.silent_until = self.now + 20

        self.on_sent = silence_touchscreen
        self.actions = [(3.0, self.command(max_exhaust_target="90")), (60.0, self.command(max_exhaust_target="91"))]
        self.run_loop(200, poll_interval=60)
        self.assertEqual(self.sent[-1][1], self.target_writes()[0])
        self.assertEqual(self.published("probe_status")[-1], "Locked: touchscreen did not recover; MED not verified")

    def test_poll_retries_one_missed_reading_and_publishes_the_rest(self) -> None:
        for lost, exhaust_speed in ((1, ["2100"]), (2, [])):
            with self.subTest(lost=lost):
                self.setUp()
                self.lost_replies = {monitor.Register.EXHAUST_FAN_SPEED: lost}
                self.run_loop(80, poll_interval=60, writable=False)
                self.assertEqual(
                    [float(value) for value in self.published("exhaust_fan_speed")], [float(v) for v in exhaust_speed]
                )
                self.assertEqual([float(value) for value in self.published("power_draw")], [45])

    def test_target_commands_do_not_hold_back_measurements(self) -> None:
        self.actions = [
            (float(second), self.command(med_exhaust_target=str(50 + second % 2))) for second in range(3, 200)
        ]
        self.run_loop(200, poll_interval=60)
        polls = self.times_read(monitor.Register.POWER)
        self.assertGreaterEqual(len(polls), 3)
        self.assertLess(max(after - before for before, after in zip(polls, polls[1:], strict=False)), 75)

    def test_touchscreen_change_wins_over_home_assistant(self) -> None:
        def touchscreen_write() -> None:
            self.apply_write(MED_WRITE)
            self.events.append((self.now, packet(0x10, 0x12, MED_WRITE)))

        for writable in (True, False):
            with self.subTest(writable=writable):
                self.setUp()
                if writable:
                    self.actions = [
                        (3.0, self.command(med_exhaust_target="59")),
                        (3.2, self.command(max_exhaust_target="90")),
                    ]
                self.actions.append((3.3, touchscreen_write))
                self.run_loop(45, writable=writable)
                self.assertEqual(self.target_writes(), [])
                if writable:
                    self.assertEqual(self.reported_target("med_exhaust_target"), 55)
                else:
                    self.assertEqual(self.sent, [])

    def test_mqtt_outage_does_not_lose_results_or_apply_old_commands(self) -> None:
        # MQTT can be online before the bridge gets the connection event. The bridge does
        # not see an outage that starts and ends between two loop passes.
        for online_at, event_at in ((20.0, 25.0), (3.3, 3.3)):
            with self.subTest(online_at=online_at):
                self.setUp()
                self.actions = [
                    (3.0, self.command(med_exhaust_target="59")),
                    (3.2, self.command(max_exhaust_target="90")),
                    (3.2, lambda: self.requests.put(True)),
                    (3.3, self.go_offline),
                    (online_at, self.go_online),
                    (event_at, self.connected.set),
                ]
                self.run_loop(60)
                self.assertEqual((self.registers["0822"], self.registers["0f50"]), (59, 106))
                self.assertEqual(self.reported_target("med_exhaust_target"), 59)
                self.assertEqual(len(self.times_read(monitor.Register.POWER)), 1)

    def test_requests_stay_inside_the_handoff_window(self) -> None:
        def stall() -> None:
            self.now += publish_time

        for publish_time, oversleep, slow_call in (
            (0.005, 0.0, ""),
            (0.005, 0.0015, ""),
            (0.024, 0.0, ""),
            (0.0, 0.0, "read"),
            (0.0, 0.0, "bus check"),
        ):
            with self.subTest(publish_time=publish_time, oversleep=oversleep, slow_call=slow_call):
                self.setUp()
                self.oversleep = oversleep
                self.slow_call = slow_call
                self.client.on_publish_call = stall
                # Uneven times put the stalls at different points of the bus cycle.
                self.actions = [
                    (3 + 1.007 * step, self.command(med_exhaust_target=str(59 + step % 2))) for step in range(100)
                ]
                self.run_loop(120, poll_interval=60)
                self.assertGreater(len(self.sent), 5)
                for when, payload in self.sent:
                    age = when - max(handoff for handoff in self.handoffs if handoff <= when)
                    self.assertLessEqual(age, 0.0061 if payload[0] == 0x40 else 0.0081)

    def test_targets_are_read_every_ten_minutes(self) -> None:
        for lost_replies in ({}, {"0f50": ALWAYS}):
            with self.subTest(lost_replies=lost_replies):
                self.setUp()
                self.lost_replies = dict(lost_replies)
                self.run_loop(1300)
                self.assertEqual(len(self.times_read(monitor.Register.MIN_SUPPLY_TARGET)), 3)
