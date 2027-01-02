import os
import pty
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Sequence
from contextlib import closing, suppress
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace
from typing import override
from unittest.mock import patch

import msgspec
import paho.mqtt.client as mqtt

from broan_erv_bridge import __main__ as bridge
from broan_erv_bridge import bus, config, control, protocol
from broan_erv_bridge.mqtt import MqttConnection

# Keep the simulator's wire layout independent of the bridge decoder.
FRAME_PAYLOAD = slice(5, -2)
FIRST_REGISTER = slice(1, 3)
SECOND_REGISTER = slice(8, 10)
MODE_VALUE = 4
WRITE_FIELDS = slice(1, None)
READ_COMMAND = b"\x20"
WRITE_COMMAND = b"\x40"
ALWAYS = 1000
DEVICE = config.DeviceSettings("attic", "Attic ERV", "Broan", "B160E75RS")
LIMITS = config.TargetSettings(35, 106)
MED_WRITE = bytes.fromhex("40 06 22 04 00 00 8c 42 08 22 04 00 00 5c 42")
CONTROLS = """
[polling]
enabled = true
timed_override = true
interval_seconds = 0
[writable_targets]
lowest_cfm = 35
highest_cfm = 106
"""
PASSIVE = """
[polling]
enabled = false
interval_seconds = 0
"""


def packet(target: int, sender: int, payload: bytes) -> bytes:
    body = bytes((1, target, sender, 1, len(payload))) + payload
    return body + bytes(((1 - sum(body)) & 255, 4))


def reading(target: int, register: str, value: float) -> bytes:
    return packet(target, 0x10, bytes.fromhex(f"21 {register} 04") + struct.pack("<f", value))


class SimulatedErv:
    """The bytes that a B160E75RS and its touchscreen put on the bus."""

    def __init__(self) -> None:
        self.registers: dict[str, float] = {
            **{"0a50": 35, "0b50": 35, "0622": 70, "0822": 55, "0e50": 106, "0f50": 106},
            **{"0510": 70, "0610": 55, "0310": 1800, "0410": 2100, "2350": 45},
        }
        self.mode = 4
        self.base_mode = 11
        self.reports_base_mode = True

    def exchange(self) -> bytes:
        return packet(0x10, 0x12, bytes.fromhex("20 07 20")) + packet(
            0x12, 0x10, bytes.fromhex("21 07 20 04") + bytes((self.mode, 0, 0, 0))
        )

    def handoff(self) -> bytes:
        # Telemetry in the same chunk makes the bridge publish before it uses the handoff.
        telemetry = reading(0x12, "01e0", 10)
        if self.reports_base_mode:
            telemetry += packet(0x12, 0x10, bytes.fromhex("21 02 20 04") + bytes((self.base_mode, 0, 0, 0)))
        return telemetry + packet(0x10, 0x12, b"\x04") + packet(0x12, 0x10, b"\x05")

    def answer(self, payload: bytes) -> bytes:
        register = payload[FIRST_REGISTER].hex()
        if payload.startswith(READ_COMMAND):
            return reading(0x13, register, self.registers[register])
        self.apply_write(payload)
        return packet(0x13, 0x10, b"\x41" + payload[SECOND_REGISTER] + payload[FIRST_REGISTER])

    def apply_write(self, payload: bytes) -> None:
        if payload.startswith(bytes.fromhex("40012204")):
            self.mode = 5
            return
        if payload[FIRST_REGISTER].hex() == "0020":
            self.base_mode = payload[MODE_VALUE]
            return
        for register, length, value in struct.iter_unpack("<2sBf", payload[WRITE_FIELDS]):
            if length != struct.calcsize("<f"):
                raise ValueError("Invalid airflow field length")
            self.registers[register.hex()] = value
        if payload[FIRST_REGISTER].hex() == "0e50":
            # The B160E75RS resets MED by itself after a MAX write.
            for low, medium, high in (("0a50", "0622", "0e50"), ("0b50", "0822", "0f50")):
                self.registers[medium] = self.registers[low] + 0.4 * (self.registers[high] - self.registers[low])


class FrameTest(unittest.TestCase):
    def test_only_standalone_commands_grant_a_handoff(self) -> None:
        for release, take in (("04 00", "05"), ("04", "05 00"), ("", "05")):
            controller = bus.BusController(None, MqttConnection())
            controller.observe_frame(protocol.decode_frame(packet(0x10, 0x12, bytes.fromhex(release))), 1)
            controller.observe_frame(protocol.decode_frame(packet(0x12, 0x10, bytes.fromhex(take))), 2)
            self.assertIsNone(controller.handoff)

    def test_truncated_reply_discards_prior_countdown_but_keeps_probe_address(self) -> None:
        payload = bytes.fromhex("21 03 30 04 3c 00 00 00 07 20 04 05")
        frame = protocol.decode_frame(packet(0x13, 0x10, payload))
        self.assertEqual(frame.readings, {})
        self.assertIsNone(frame.remaining_seconds)
        controller = bus.BusController(None, MqttConnection())
        controller.observe_frame(frame, 1)
        self.assertTrue(controller.locked)


class OverrideTest(unittest.TestCase):
    def test_override_deadline_at_one_day_limit(self) -> None:
        deadline = control.parse_override(b"1800086400", now=100, epoch=1_800_000_000)
        self.assertEqual(deadline, control.OverrideDeadline(until=86_500))
        with self.assertRaises(ValueError):
            control.parse_override(b"1800086401", now=100, epoch=1_800_000_000)

    def test_reject_invalid_or_expired_deadlines(self) -> None:
        for invalid in (b"on", b"0", b"1800000000", b"1900000000"):
            with self.assertRaises(ValueError):
                control.parse_override(invalid, 100, 1800000000)


class EndToEndTest(unittest.TestCase):
    """Run the bridge program with a real broker and a pseudoterminal as the serial port."""

    @override
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.config = Path(directory.name) / "settings.toml"
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            self.port = reservation.getsockname()[1]
        broker = subprocess.Popen(["mosquitto", "-p", str(self.port)], stderr=subprocess.DEVNULL)
        self.addCleanup(stop_process, broker)
        self.wait_for(self.broker_accepts_connections)
        self.received: list[tuple[str, bytes]] = []
        self.home_assistant = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.home_assistant.on_message = lambda _client, _userdata, message: self.received.append(
            (message.topic, message.payload)
        )
        self.home_assistant.connect("127.0.0.1", self.port)
        self.home_assistant.subscribe("#")
        self.home_assistant.loop_start()
        self.addCleanup(self.home_assistant.loop_stop)
        self.addCleanup(self.home_assistant.disconnect)

    def broker_accepts_connections(self) -> bool:
        with suppress(OSError), closing(socket.create_connection(("127.0.0.1", self.port), timeout=0.1)):
            return True
        return False

    def wait_for(self, condition: Callable[[], bool], every: Callable[[], object] = lambda: None) -> None:
        """Wait for the condition. Do the action again each 5 seconds, as an automation can."""
        deadline = time.monotonic() + 30
        next_action = 0.0
        while not condition():
            self.assertLess(time.monotonic(), deadline, "The expected result did not arrive")
            if time.monotonic() >= next_action:
                every()
                next_action = time.monotonic() + 5
            time.sleep(0.02)

    def latest(self, topic: str) -> bytes | None:
        return next((payload for name, payload in reversed(self.received) if name == topic), None)

    def discovery(self, component: str, key: str) -> dict[str, object]:
        topic = f"homeassistant/{component}/attic/{key}/config"
        self.wait_for(lambda: bool(self.latest(topic)))
        return msgspec.json.decode(self.latest(topic) or b"", type=dict[str, object])

    def start_bridge(self, polling: str) -> tuple[subprocess.Popen[bytes], int]:
        """Return the program and the other end of its serial port."""
        master_fd, serial_port = pty.openpty()
        self.addCleanup(os.close, master_fd)
        self.addCleanup(os.close, serial_port)
        self.config.write_text(
            f"""
[mqtt]
url = "mqtt://127.0.0.1:{self.port}"
[device]
id = "attic"
name = "Attic ERV"
manufacturer = "Broan"
model = "B160E75RS"
[serial]
port = "{os.ttyname(serial_port)}"
{polling}"""
        )
        process = subprocess.Popen([sys.executable, "-m", "broan_erv_bridge", "--config", str(self.config)])
        self.addCleanup(stop_process, process)
        return process, master_fd

    def run_bus(self, master_fd: int, erv: SimulatedErv, writes: list[bytes], stop: threading.Event) -> None:
        buffer = bytearray()
        os.set_blocking(master_fd, False)
        while not stop.is_set():
            for _ in range(2):
                os.write(master_fd, erv.exchange())
                time.sleep(0.01)
            os.write(master_fd, packet(0x12, 0x10, bytes.fromhex("21 03 30 04 00 00 00 00")) + erv.handoff())
            time.sleep(0.012)
            with suppress(BlockingIOError):
                buffer.extend(os.read(master_fd, 4096))
            for frame in protocol.extract_frames(buffer):
                payload = frame[FRAME_PAYLOAD]
                if payload.startswith(WRITE_COMMAND):
                    writes.append(payload)
                os.write(master_fd, erv.answer(payload))

    def test_override_requires_polling(self) -> None:
        process, _ = self.start_bridge(PASSIVE + "timed_override = true\n")
        self.assertEqual(process.wait(timeout=3), 2)

    def test_home_assistant_controls_the_erv(self) -> None:
        erv = SimulatedErv()
        writes: list[bytes] = []
        stop = threading.Event()
        process, master_fd = self.start_bridge(CONTROLS)
        traffic = threading.Thread(target=self.run_bus, args=(master_fd, erv, writes, stop))
        traffic.start()
        self.addCleanup(traffic.join)
        self.addCleanup(stop.set)
        mode = self.discovery("select", "mode")
        self.assertEqual(mode["options"], ["MIN", "MED", "MAX"])
        self.wait_for(lambda: self.latest(str(mode["state_topic"])) == b"MED")
        self.wait_for(
            lambda: self.latest(str(mode["state_topic"])) == b"MIN",
            every=lambda: self.home_assistant.publish(str(mode["command_topic"]), b"MIN"),
        )
        exhaust = self.discovery("number", "med_exhaust_target")
        self.wait_for(
            lambda: b'"value": 60.0' in (self.latest(str(exhaust["state_topic"])) or b""),
            every=lambda: self.home_assistant.publish(str(exhaust["command_topic"]), b"60"),
        )
        self.assertEqual(writes[0], bytes.fromhex("40 00 20 01 09"))
        self.assertEqual((erv.base_mode, erv.registers["0622"], erv.registers["0822"]), (9, 70, 60))

        self.home_assistant.publish("erv/attic/override_until", str(int(time.time()) + 300))
        self.wait_for(lambda: erv.mode == 5)
        self.assertEqual(writes[-1], bytes.fromhex("40 01 22 04 78 00 00 00 00 20 01 02"))

        # Without the table, the controls go away and the targets are read-only sensors.
        stop_process(process)
        self.received.clear()
        _, master_fd = self.start_bridge(PASSIVE)
        self.assertNotIn("command_topic", self.discovery("sensor", "med_exhaust_target"))
        for component in ("select/attic/mode", "number/attic/med_exhaust_target", "button/attic/refresh_airflow"):
            self.wait_for(lambda topic=f"homeassistant/{component}/config": self.latest(topic) == b"")

        power = self.discovery("sensor", "power_draw")
        self.assertEqual(power["unit_of_measurement"], "W")
        corrupt = reading(0x12, "2350", 999)[:-1] + b"\x02"
        incomplete = packet(0x12, 0x10, reading(0x12, "2350", 88)[FRAME_PAYLOAD] + b"\x05\x10")
        captured = bytes.fromhex("01 12 10 01 08 21 23 50 04 17 39 96 42 15 04")
        os.write(master_fd, corrupt + incomplete + reading(0x12, "2350", -1) + captured)
        self.wait_for(lambda: self.latest(str(power["state_topic"])) is not None)
        self.assertEqual(self.latest(str(power["state_topic"])), b"75.11")


def stop_process(process: subprocess.Popen[bytes]) -> None:
    process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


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


class BusScenarioTest(unittest.TestCase):
    """Run the bridge loop on a simulated clock, for faults and times that a real bus cannot repeat."""

    CYCLE = 0.06

    @override
    def setUp(self) -> None:
        self.now = 100.0
        self.start = self.now
        self.end = self.now
        self.erv = SimulatedErv()
        self.client = RecordingClient()
        self.connection = MqttConnection()
        self.connection.connect()
        # Each message is built when the bridge reads it, from the state of the ERV at that time.
        self.events: list[tuple[float, Callable[[], bytes]]] = []
        self.next_cycle = self.now
        self.actions: list[tuple[float, Callable[[], None]]] = []
        self.sent: list[tuple[float, bytes]] = []
        self.handoffs: list[float] = []
        self.lost_replies: dict[str, int] = {}
        self.on_sent: Callable[[bytes], None] = lambda _payload: None
        self.silent_until = self.no_handoff_until = 0.0
        self.oversleep = 0.0
        self.slow_call = ""
        self.calls = 0

    def spend_time(self, call: str) -> None:
        """Delay every fourth call of one kind."""
        if call == self.slow_call:
            self.calls += 1
            if self.calls % 4 == 0:
                self.now += 0.004

    def add_cycle(self) -> None:
        start, self.next_cycle = self.next_cycle, self.next_cycle + self.CYCLE
        if start < self.silent_until:
            return
        self.events += [(start, self.erv.exchange), (start + 0.01, self.erv.exchange)]
        if start >= self.no_handoff_until:
            self.events.append((start + 0.02, self.erv.handoff))
            self.handoffs.append(start + 0.02 - self.start)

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
        ready = [build() for when, build in self.events if when <= self.now]
        self.events = [event for event in self.events if event[0] > self.now]
        return b"".join(ready)

    def fake_write(self, _fd: int, data: bytes) -> int:
        payload = data[FRAME_PAYLOAD]
        self.assertEqual(data, packet(0x10, 0x13, payload))
        self.sent.append((self.now - self.start, payload))
        self.on_sent(payload)
        register = payload[FIRST_REGISTER].hex()
        answer = self.erv.answer(payload)
        if self.lost_replies.get(register, 0) > 0:
            self.lost_replies[register] -= 1
        else:
            self.events.append((self.now + 0.01, lambda: answer))
        return len(data)

    def run_loop(self, seconds: float, *, poll_interval: int = 0, writable: bool = True) -> None:
        self.end = self.start + seconds
        with (
            patch.object(bridge, "time", SimpleNamespace(monotonic=lambda: self.now)),
            patch.object(bus, "time", SimpleNamespace(monotonic=lambda: self.now)),
            patch.object(bridge, "select", SimpleNamespace(select=self.fake_select)),
            patch.object(bus, "select", SimpleNamespace(select=self.fake_select)),
            patch.object(bridge, "os", SimpleNamespace(read=self.fake_read, write=self.fake_write)),
            patch.object(bus, "os", SimpleNamespace(read=self.fake_read, write=self.fake_write)),
            self.assertRaises(LoopStopped),
        ):
            bridge.run_bridge(
                self.client,
                0,
                DEVICE,
                config.PollingSettings(enabled=True, interval_seconds=poll_interval),
                self.connection,
                LIMITS if writable else None,
            )

    def times_read(self, register: protocol.Register) -> list[float]:
        return [when for when, payload in self.sent if payload == READ_COMMAND + bytes.fromhex(register)]

    def writes(self) -> list[bytes]:
        return [payload for _, payload in self.sent if payload.startswith(WRITE_COMMAND)]

    def published(self, name: str) -> list[str]:
        return [payload for topic, payload in self.client.published if topic.endswith(f"/{name}")]

    def reported_targets(self) -> list[object]:
        """Return the values that Home Assistant shows, from MIN supply to MAX exhaust."""
        return [
            msgspec.json.decode(self.published(key)[-1], type=dict[str, object])["value"]
            for key in protocol.TARGET_BY_KEY
        ]

    def set_target(self, **targets: str) -> Callable[[], None]:
        def send() -> None:
            for key, payload in targets.items():
                self.connection.receive_setting(DEVICE, LIMITS, DEVICE.target_topic(key), payload.encode())

        return send

    def set_mode(self, mode: str) -> Callable[[], None]:
        return lambda: self.connection.receive_setting(DEVICE, LIMITS, DEVICE.mode_topic, mode.encode())

    def stop_mode_reports(self) -> None:
        self.erv.reports_base_mode = False

    def touch(self, payload: bytes) -> Callable[[], None]:
        """Change a setting on the touchscreen."""

        def write() -> None:
            self.erv.apply_write(payload)
            self.events.append((self.now, lambda: packet(0x10, 0x12, payload)))

        return write

    def test_mode_follows_home_and_away(self) -> None:
        # The bridge does not send a change again if the acknowledgement is lost.
        self.lost_replies = {"0020": 1}
        self.actions = [(3.0, self.set_mode("MIN")), (13.0, self.set_mode("MED"))]
        self.run_loop(23)
        self.assertEqual(self.writes(), [bytes.fromhex("40 00 20 01 09"), bytes.fromhex("40 00 20 01 0b")])
        self.assertEqual([mode for mode, _ in groupby(self.published("base_mode"))], ["MED", "MIN", "MED"])
        statuses = self.published("probe_status")
        self.assertLess(statuses.index("Mode change not acknowledged"), statuses.index("Mode change accepted"))

    def test_mode_waits_for_older_airflow_pair(self) -> None:
        self.erv.registers.update({"0622": 63.4, "0822": 63.4})
        self.actions = [
            (3, self.set_target(med_supply_target="70")),
            (3, self.set_mode("MIN")),
            (3, self.set_target(med_exhaust_target="55")),
        ]
        self.run_loop(23)
        self.assertEqual(self.writes(), [MED_WRITE, bytes.fromhex("40 00 20 01 09")])

    def test_new_mode_keeps_its_place_ahead_of_airflow(self) -> None:
        self.erv.registers.update({"0622": 63.4, "0822": 63.4})
        self.actions = [
            (3, self.set_mode("MAX")),
            (3, self.set_target(med_supply_target="70", med_exhaust_target="55")),
            (3, self.set_mode("MIN")),
        ]
        self.run_loop(23)
        self.assertEqual(self.writes(), [bytes.fromhex("40 00 20 01 09"), MED_WRITE])

    def test_airflow_changes_reach_the_erv(self) -> None:
        self.erv.registers.update({"0622": 63.4, "0822": 63.4})
        self.actions = [
            (3.0, self.set_target(med_supply_target="70", med_exhaust_target="55")),
            (13.0, self.set_target(min_supply_target="36")),
            (23.0, self.set_target(max_exhaust_target="90")),
        ]
        self.run_loop(33)
        self.assertEqual(
            self.writes(),
            [
                MED_WRITE,
                bytes.fromhex("40 0a 50 04 00 00 10 42 0b 50 04 00 00 0c 42"),
                bytes.fromhex("40 0e 50 04 00 00 d4 42 0f 50 04 00 00 b4 42"),
                MED_WRITE,
            ],
        )
        self.assertEqual(self.reported_targets(), [36, 35, 70, 55, 106, 90])
        self.assertEqual(self.published("probe_status").count("Targets confirmed"), 3)

    def test_med_is_restored_after_a_max_change_in_spite_of_a_disturbance(self) -> None:
        def block_handoffs() -> None:
            self.no_handoff_until = self.now + bus.REFRESH_TIMEOUT

        def stop_fans() -> None:
            self.erv.mode = 0

        def choose_mode() -> None:
            self.set_mode("MIN")()
            self.actions.append((self.now - self.start + 0.03, self.touch(bytes.fromhex("40 00 20 01 0a"))))

        reads = len(protocol.TARGETS)
        for disturb, at_request in ((block_handoffs, reads), (stop_fans, reads + 1), (choose_mode, reads + 1)):
            with self.subTest(disturb.__name__):
                self.setUp()
                self.on_sent = lambda _payload, act=disturb, at=at_request: act() if len(self.sent) == at else None
                self.actions = [(3.0, self.set_target(max_exhaust_target="90"))]
                self.run_loop(20)
                self.assertEqual(
                    [self.erv.registers[key] for key in ("0622", "0822", "0e50", "0f50")], [70, 55, 106, 90]
                )
                self.assertEqual(self.erv.base_mode, 10 if disturb is choose_mode else 11)

    def countdown(self, seconds: int) -> None:
        payload = bytes.fromhex("21 03 30 04") + seconds.to_bytes(4, "little")
        self.events.append((self.now, lambda: packet(0x12, 0x10, payload)))

    def override_command(self, command: bytes | int) -> None:
        epoch = 1800000000 + self.now - self.start
        match command:
            case int(seconds):
                payload = str(int(epoch) + seconds).encode()
            case bytes():
                payload = command
        self.connection.receive_override(payload, self.now, epoch)

    def demand(self) -> None:
        self.override_command(120)
        self.countdown(0)

    def expire_override(self) -> None:
        self.erv.mode = 4
        self.countdown(0)

    def test_release_during_final_override_handoff(self) -> None:
        encode = protocol.override_write

        def release_before_write(seconds: int) -> bytes:
            payload = encode(seconds)
            if seconds == 1:
                self.override_command(b"release")
            return payload

        self.actions = [
            (3, self.demand),
            (10, lambda: self.countdown(113)),
            (10, lambda: self.override_command(b"off")),
        ]
        with patch.object(protocol, "override_write", release_before_write):
            self.run_loop(13)
        self.assertEqual(len(self.writes()), 1)

    def test_release_then_renew_in_same_bus_cycle(self) -> None:
        def renew() -> None:
            self.countdown(60)
            self.override_command(b"release")
            self.override_command(120)

        self.actions = [(3, self.demand), (63, renew), (124, self.expire_override)]
        self.run_loop(128)
        self.assertEqual(len(self.writes()), 2)
        self.assertGreaterEqual(max(t for t, payload in self.sent if payload.startswith(WRITE_COMMAND)), 124)

    def test_stale_base_mode_does_not_block_target_reads(self) -> None:
        self.actions = [(9, self.stop_mode_reports), (15, self.demand)]
        self.actions.extend((i, lambda: self.countdown(0)) for i in range(16, 40))
        self.run_loop(40)
        self.assertEqual(self.writes(), [])
        self.assertEqual(len(self.times_read(protocol.Register.MIN_SUPPLY_TARGET)), 1)

    def test_touchscreen_override_needs_new_countdown(self) -> None:
        def takeover() -> None:
            # The next active-mode report still shows the previous speed.
            payload = bytes.fromhex("40 01 22 04 b0 04 00 00 00 20 01 02")
            self.events.append((self.now, lambda: packet(0x10, 0x12, payload)))

        self.actions = [
            (2.7, lambda: self.countdown(0)),
            (3, takeover),
            (3.1, lambda: self.override_command(120)),
            (3.7, lambda: self.countdown(1200)),
        ]
        self.run_loop(6)
        self.assertEqual(self.writes(), [])

    def test_shorter_deadline_during_settling(self) -> None:
        for requested, expected in ((2, 1), (36, 30)):
            with self.subTest(requested=requested):
                self.setUp()
                self.actions = [
                    (3, self.demand),
                    (4, lambda seconds=requested: self.override_command(seconds)),
                    (10, lambda: self.countdown(113)),
                ]
                self.run_loop(13)
                self.assertEqual(self.writes(), [protocol.override_write(120), protocol.override_write(expected)])

    def test_relay_during_settling_ends_ownership(self) -> None:
        self.actions = [
            (3, self.demand),
            (4, lambda: self.countdown(4294966)),
            (10, lambda: self.countdown(113)),
            (10, lambda: self.override_command(b"off")),
        ]
        self.run_loop(13)
        self.assertEqual(len(self.writes()), 1)

    def test_offline_discards_demand_before_callback(self) -> None:
        def outage() -> None:
            self.demand()
            self.client.online = False

        self.actions = [(3, outage), (4, lambda: setattr(self.client, "online", True)), (8, self.connection.connect)]
        self.run_loop(12)
        self.assertEqual(self.writes(), [])

    def test_reconnect_does_not_renew_previous_timer(self) -> None:
        self.actions = [
            (3, lambda: self.override_command(300)),
            (3, lambda: self.countdown(0)),
            (10, self.connection.disconnect),
            (11, self.connection.connect),
            (63, lambda: self.countdown(60)),
        ]
        self.run_loop(66)
        self.assertEqual(len(self.writes()), 1)

    def test_override_reconnect(self) -> None:
        def disconnect() -> None:
            self.demand()
            self.client.online = False
            self.connection.disconnect()

        def reconnect() -> None:
            self.connection.connect()
            self.demand()

        self.actions = [(3, disconnect), (4, lambda: setattr(self.client, "online", True)), (8, reconnect)]
        self.run_loop(12)
        self.assertEqual(len(self.writes()), 1)
        self.assertGreaterEqual(next(t for t, payload in self.sent if payload.startswith(WRITE_COMMAND)), 8)

    def test_external_override_replaces_bridge_timer(self) -> None:
        def takeover() -> None:
            self.events.append((self.now, lambda: packet(0x10, 0x12, payload)))
            self.countdown(113)
            self.override_command(b"off")

        for payload in (bytes.fromhex("40 01 22 04 1e 00 00 00 00 20 01 02"), bytes.fromhex("40 00 20 01 02")):
            with self.subTest(payload=payload.hex()):
                self.setUp()
                self.actions = [(3, self.demand), (10, takeover)]
                self.run_loop(13)
                self.assertEqual(len(self.writes()), 1)

    def test_unexpected_short_countdown_stops_renewal(self) -> None:
        for when in (7, 10):
            with self.subTest(when=when):
                self.setUp()
                self.actions = [(3, self.demand), (when, lambda: self.countdown(30))]
                self.run_loop(13)
                self.assertEqual(len(self.writes()), 1)

    def test_ignored_start_waits_for_fresh_demand(self) -> None:
        self.actions = [(3, self.demand), (10, lambda: self.countdown(0)), (18, self.demand)]
        with patch.object(self.erv, "apply_write", return_value=None):
            self.run_loop(22)
        self.assertEqual(len(self.writes()), 2)
        self.assertGreaterEqual([t for t, payload in self.sent if payload.startswith(WRITE_COMMAND)][1], 18)

    def test_override_renewal_and_cancel(self) -> None:
        def renew() -> None:
            self.override_command(120)
            self.countdown(60)

        def stop() -> None:
            self.countdown(113)
            self.override_command(b"off")

        self.actions = [
            (3, self.demand),
            (62, lambda: self.override_command(120)),
            (62, lambda: self.countdown(61)),
            (63, renew),
            (70, stop),
        ]
        self.run_loop(74)
        run = bytes.fromhex("40 01 22 04 78 00 00 00 00 20 01 02")
        cancel = bytes.fromhex("40 01 22 04 01 00 00 00 00 20 01 02")
        self.assertEqual(self.writes(), [run, run, cancel])
        self.assertGreaterEqual([t for t, payload in self.sent if payload == run][1], 63)

    def test_override_yields_to_relay_or_release(self) -> None:
        for remaining, command, delay in (
            (4294966, b"off", 1),
            (1200, b"off", 1),
            (113, b"release", 1),
            (113, b"release", 0),
        ):
            with self.subTest(remaining=remaining, delay=delay):
                self.setUp()

                def takeover(remaining: int = remaining, command: bytes = command) -> None:
                    self.countdown(remaining)
                    self.override_command(command)

                self.actions = [(3, self.demand), (10, takeover), (10 + delay, lambda: self.override_command(b"off"))]
                self.run_loop(13)
                self.assertEqual(len(self.writes()), 1)
                self.assertEqual(self.published("override_timer")[-1], str(remaining))

    def test_confirmed_timer_expires_with_clock_drift(self) -> None:
        self.actions = [
            (3, lambda: self.override_command(300)),
            (3, lambda: self.countdown(0)),
            (10, lambda: self.countdown(113)),
            # No renewal opportunity before the timer expires a second early.
            (122, self.expire_override),
        ]
        self.run_loop(127)
        self.assertEqual(len(self.writes()), 2)

    def test_override_expires_without_new_demand(self) -> None:
        self.actions = [(3, self.demand), (63, lambda: self.countdown(60)), (124, self.expire_override)]
        self.run_loop(128)
        self.assertEqual(len(self.writes()), 1)

    def test_unsafe_changes_are_not_written(self) -> None:
        scenarios: tuple[tuple[str, dict[str, str], dict[str, float], dict[str, int]], ...] = (
            ("MIN above MED", {"min_supply_target": "80"}, {}, {}),
            ("current value not readable", {"med_exhaust_target": "60"}, {}, {"0f50": ALWAYS}),
            ("other side outside limits", {"med_supply_target": "80"}, {"0b50": 30, "0822": 32}, {}),
        )
        for name, targets, registers, lost_replies in scenarios:
            with self.subTest(name):
                self.setUp()
                self.erv.registers.update(registers)
                self.lost_replies = lost_replies
                self.actions = [(3.0, self.set_target(**targets))]
                self.run_loop(10)
                self.assertGreaterEqual(len(self.sent), len(protocol.TARGETS))
                self.assertEqual(self.writes(), [])
        for command in (
            *(self.set_target(med_exhaust_target=payload) for payload in ("34", "107", "55.5", "")),
            self.set_target(power_draw="55"),
            self.set_mode("Standby"),
        ):
            with self.assertRaises(ValueError):
                command()

    def test_stopped_erv_is_not_started(self) -> None:
        def stop_fans(_payload: bytes) -> None:
            self.erv.mode = 0

        def report_standby() -> None:
            self.erv.base_mode = 1

        min_mode = (3.0, self.set_mode("MIN"))
        touch_standby = (2.95, self.touch(bytes.fromhex("40 00 20 01 01")))
        for name, mode, base_mode, actions in (
            ("fans stopped", 0, 11, [min_mode]),
            ("standby during override", 5, 1, [min_mode]),
            ("standby before the handoff", 4, 11, [min_mode, (3.001, report_standby)]),
            ("standby not reported yet", 4, 11, [(2.9, self.stop_mode_reports), touch_standby, min_mode]),
            ("fans stop during a MIN change", 4, 11, [(3.0, self.set_target(min_supply_target="36"))]),
            ("fans stop during a MAX change", 4, 11, [(3.0, self.set_target(max_exhaust_target="90"))]),
        ):
            with self.subTest(name):
                self.setUp()
                self.erv.mode, self.erv.base_mode = mode, base_mode
                self.on_sent = stop_fans
                self.actions = actions
                self.run_loop(20)
                self.assertEqual(self.writes(), [])

    def test_touchscreen_choice_wins(self) -> None:
        self.actions = [
            (3.0, self.set_target(med_exhaust_target="59")),
            (3.2, self.set_target(max_exhaust_target="90")),
            (3.3, self.touch(MED_WRITE)),
        ]
        self.run_loop(45)
        self.assertEqual(self.writes(), [])
        self.assertEqual(self.reported_targets(), [35, 35, 70, 55, 106, 106])

        # The tap comes before the write, or just after it.
        for request_at, touch_at, writes, status in (
            (3.0, 3.001, 0, "Mode changed on touchscreen; request canceled"),
            (3.0, 3.05, 1, "Mode change accepted"),
        ):
            with self.subTest(request_at=request_at, touch_at=touch_at):
                self.setUp()
                touch = self.touch(bytes.fromhex("40 00 20 01 0a"))
                self.actions = [(request_at, self.set_mode("MIN")), (touch_at, touch)]
                self.actions.sort(key=lambda action: action[0])
                self.run_loop(9)
                self.assertEqual(len(self.writes()), writes)
                self.assertEqual(self.erv.base_mode, 10)
                self.assertEqual(self.published("probe_status")[-1], status)

    def test_reset_of_another_target_is_reported(self) -> None:
        def reset_min(payload: bytes) -> None:
            if payload.startswith(WRITE_COMMAND):
                self.erv.registers["0b50"] = 40

        self.on_sent = reset_min
        self.actions = [(3.0, self.set_target(med_exhaust_target="60"))]
        self.run_loop(10)
        self.assertEqual(self.reported_targets(), [35, 40, 70, 60, 106, 106])
        self.assertEqual(self.published("probe_status")[-1], "Targets differ from the requested values")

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
                    (3 + 1.007 * step, self.set_target(med_exhaust_target=str(59 + step % 2))) for step in range(60)
                ]
                self.run_loop(65)
                self.assertGreater(len(self.sent), 5)
                for when, payload in self.sent:
                    age = when - max(handoff for handoff in self.handoffs if handoff <= when)
                    self.assertLessEqual(age, 0.0061 if payload.startswith(WRITE_COMMAND) else 0.0081)

    def test_change_without_a_safe_handoff_is_dropped(self) -> None:
        # Each wait ends too late for a write, but not for a read.
        self.oversleep = 0.0015
        self.actions = [(3.0, self.set_target(med_exhaust_target="60")), (20.0, self.set_mode("MIN"))]
        self.run_loop(45)
        self.assertEqual(self.writes(), [])
        self.assertEqual(self.reported_targets(), [35, 35, 70, 55, 106, 106])
        statuses = self.published("probe_status")
        self.assertIn("No eligible handoff for a write; MED not verified", statuses)
        self.assertIn("No eligible handoff for a write", statuses)

    def test_bridge_stops_transmitting_when_the_touchscreen_does_not_recover(self) -> None:
        def silence_touchscreen(payload: bytes) -> None:
            if payload.startswith(WRITE_COMMAND):
                self.silent_until = self.now + 20

        self.on_sent = silence_touchscreen
        self.actions = [(3.0, self.set_target(max_exhaust_target="90")), (60.0, self.set_mode("MIN"))]
        self.run_loop(130, poll_interval=60)
        self.assertEqual(self.sent[-1][1], self.writes()[0])
        self.assertEqual(self.published("probe_status")[-1], "Locked: touchscreen did not recover; MED not verified")

    def test_poll_retries_one_missed_reading_and_publishes_the_rest(self) -> None:
        for lost, exhaust_speed in ((1, ["2100.0"]), (2, [])):
            with self.subTest(lost=lost):
                self.setUp()
                self.lost_replies = {protocol.Register.EXHAUST_FAN_SPEED: lost}
                self.run_loop(65, poll_interval=60, writable=False)
                self.assertEqual(self.published("exhaust_fan_speed"), exhaust_speed)
                self.assertEqual(self.published("power_draw"), ["45.0"])

    def test_target_commands_do_not_hold_back_measurements(self) -> None:
        self.actions = [
            (float(second), self.set_target(med_exhaust_target=str(50 + second % 2))) for second in range(3, 140)
        ]
        self.run_loop(140, poll_interval=60)
        first, second = self.times_read(protocol.Register.POWER)
        self.assertLess(first, 75)
        self.assertLess(second - first, 75)

    def test_mqtt_outage_does_not_lose_results_or_apply_old_commands(self) -> None:
        def set_online(online: bool) -> Callable[[], None]:
            return lambda: setattr(self.client, "online", online)

        # MQTT can be online before the bridge gets the connection event. The bridge does
        # not see an outage that starts and ends between two loop passes.
        for online_at, event_at in ((20.0, 25.0), (3.3, 3.3)):
            with self.subTest(online_at=online_at):
                self.setUp()
                self.actions = [
                    (3.0, self.set_target(med_exhaust_target="59")),
                    (3.2, self.set_target(max_exhaust_target="90")),
                    (3.2, lambda: self.connection.refresh_requests.put(True)),
                    (3.3, set_online(False)),
                    (online_at, set_online(True)),
                    (event_at, self.connection.connect),
                ]
                self.run_loop(60)
                self.assertEqual((self.erv.registers["0822"], self.erv.registers["0f50"]), (59, 106))
                self.assertEqual(self.reported_targets()[3], 59)
                self.assertEqual(len(self.times_read(protocol.Register.POWER)), 1)

    def test_targets_are_read_every_ten_minutes(self) -> None:
        # A target that cannot be read must not cause more reads.
        self.lost_replies = {"0f50": ALWAYS}
        self.run_loop(640)
        self.assertEqual(len(self.times_read(protocol.Register.MIN_SUPPLY_TARGET)), 2)

    def test_old_mode_is_cleared_and_cannot_be_changed(self) -> None:
        shown_before: list[str] = []
        # The time starts at the last report, not at the last publication or connection.
        self.actions = [
            (9.0, self.stop_mode_reports),
            (12.0, self.connection.connect),
            (68.0, lambda: shown_before.extend(self.published("base_mode"))),
            (75.0, self.set_mode("MIN")),
        ]
        self.run_loop(80)
        self.assertEqual({*shown_before}, {"MED"})
        self.assertEqual(self.published("base_mode")[-1], "Unknown")
        self.assertEqual(self.writes(), [])

    def test_read_only_bridge_only_listens(self) -> None:
        self.actions = [(1.0, self.touch(MED_WRITE))]
        self.run_loop(45, writable=False)
        self.assertEqual(self.sent, [])
