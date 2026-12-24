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
from contextlib import closing
from pathlib import Path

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
            stale_config = b'{"name":"Previous active configuration"}'
            for topic in probe_topics:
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
            for topic in probe_topics:
                self.assertEqual(next_payload(topic), b"")

            corrupt = reading(0x12, "2350", 999)[:-1] + b"\x02"
            good = bytes.fromhex("01 12 10 01 08 21 23 50 04 17 39 96 42 15 04")
            negative = reading(0x12, "2350", -1)
            incomplete = packet(0x12, 0x10, reading(0x12, "2350", 88)[5:-2] + b"\x05\x10")
            os.write(master, corrupt + incomplete + negative + good)
            self.assertEqual(next_payload("erv/attic/power_draw"), b"75.11")

            subscribed.clear()
            client.subscribe([(topic, 1) for topic in probe_topics])
            self.assertTrue(subscribed.wait(5), "MQTT resubscription did not complete")
            barrier_topic = "test/retained_check"
            client.publish(barrier_topic, b"done", qos=1)
            while True:
                topic, _ = messages.get(timeout=max(0, deadline - time.monotonic()))
                if topic == barrier_topic:
                    break
                self.assertNotIn(topic, probe_topics, "Broker replayed stale probe discovery")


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
        refresh = monitor.MeasurementRefresh()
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
