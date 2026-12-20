import json
import struct
import unittest
from unittest.mock import Mock, patch

import monitor


def reply(payload: bytes) -> bytes:
    body = bytes((1, 0x13, 0x10, 1, len(payload))) + payload
    return body + bytes(((1 - sum(body)) & 255, 4))


class ProtocolTests(unittest.TestCase):
    def test_power_reply(self) -> None:
        frame = bytes.fromhex("01 13 10 01 08 21 23 50 04 17 39 96 42 14 04")
        data = bytearray(frame[:7])
        self.assertEqual(list(monitor.frames(data)), [])
        data.extend(frame[7:])
        self.assertEqual([dict(monitor.readings(f)) for f in monitor.frames(data)], [{"power_draw": 75.11}])

    def test_corrupt_footer_is_discarded(self) -> None:
        frame = reply(b"\x21\x23\x50\x04" + struct.pack("<f", 60.0))
        data = bytearray(frame[:-1] + b"\x02" + frame)
        self.assertEqual(list(monitor.frames(data)), [frame])

    def test_incomplete_record_discards_preceding_reading(self) -> None:
        frame = reply(b"\x21\x23\x50\x04" + struct.pack("<f", 60.0) + b"\x05\x10")
        self.assertEqual(list(monitor.readings(frame)), [])

    def test_negative_and_nonfinite_power_not_published(self) -> None:
        for watts in (-1.0, float("nan"), float("inf")):
            with self.subTest(watts=watts):
                frame = reply(b"\x21\x23\x50\x04" + struct.pack("<f", watts))
                self.assertEqual(list(monitor.readings(frame)), [])


class PollingTests(unittest.TestCase):
    def test_refresh_uses_five_handoffs_and_waits_for_touchscreen_recovery(self) -> None:
        for missing in (None, "exhaust_fan_speed", "supply_fan_speed"):
            with self.subTest(missing=missing):
                self.run_refresh(missing)

    def run_refresh(self, missing: str | None) -> None:
        refresh = monitor.MeasurementRefresh()
        refresh.mode, refresh.mode_at = "Medium", 10.0
        refresh.touch_reads = 3
        refresh.request(10.0)

        result = None
        for index, (register, name) in enumerate(monitor.PROBE_REGISTERS.items()):
            now = 10.1 + index * 0.7
            with (
                self.subTest(register=register),
                patch.object(monitor.select, "select", return_value=([], [], [])),
                patch.object(monitor.os, "write", side_effect=lambda _fd, packet: len(packet)) as write,
            ):
                self.assertIsNone(refresh.tick(1, now, bytearray()))
                write.assert_not_called()
                refresh.observe(bytes.fromhex("01 10 12 01 01 04 d8 04"), now, {})
                refresh.observe(bytes.fromhex("01 12 10 01 01 05 d7 04"), now + 0.001, {})
                self.assertIsNone(refresh.tick(1, now + 0.007, bytearray()))
                packet = write.call_args.args[1]
                self.assertEqual(packet[1:3], bytes.fromhex("10 13"))
                self.assertEqual(packet[5:-2], bytes.fromhex(f"20 {register}"))
                frame = reply(bytes.fromhex(f"21 {register} 04") + struct.pack("<f", 123.0))
                if name != missing:
                    refresh.observe(frame, now + 0.04, dict(monitor.readings(frame)))
                for exchange in range(3):
                    at = now + 0.05 + exchange * 0.01
                    refresh.observe(bytes.fromhex("01 10 12 01 03 20 07 20 93 04"), at, {})
                    refresh.observe(
                        bytes.fromhex("01 12 10 01 03 21 07 20 92 04"), at + 0.001, {"active_mode": "Medium"}
                    )
                    if exchange < 2:
                        self.assertIsNone(refresh.tick(1, at + 0.002, bytearray()))
                result = refresh.tick(1, now + 0.08, bytearray())
                if name == missing:
                    self.assertIsNone(result)
                    self.assertEqual(refresh.pending[0], register)
                    result = refresh.tick(1, now + 0.55, bytearray())
                if name != "power_draw":
                    self.assertIsNone(result)
                write.assert_called_once()

        self.assertEqual(result, {key: 123.0 for key in monitor.PROBE_REGISTERS.values() if key != missing})
        expected_status = {
            None: "Refreshed",
            "exhaust_fan_speed": "Partial refresh; supply pair complete",
            "supply_fan_speed": "Partial refresh; supply pair incomplete",
        }
        self.assertEqual(refresh.status, expected_status[missing])

    def test_recovery_failure_blocks_further_reads(self) -> None:
        refresh = monitor.MeasurementRefresh()
        refresh.pending = ["0510"]
        refresh.sent = 1.0
        with patch.object(monitor.os, "write") as write:
            refresh.tick(1, 4.0, bytearray())
            refresh.mode, refresh.mode_at = "Medium", 100.0
            refresh.request(100.0)
            refresh.tick(1, 100.1, bytearray())
        self.assertTrue(refresh.locked)
        self.assertEqual(refresh.status, "Locked: touchscreen did not recover")
        write.assert_not_called()

    def test_missing_power_preserves_fan_readings_after_recovery(self) -> None:
        refresh = monitor.MeasurementRefresh()
        refresh.pending = [monitor.POWER_REGISTER]
        refresh.sent = 1.0
        refresh.touch_reads = 3
        fans = dict.fromkeys(list(monitor.PROBE_REGISTERS.values())[:-1], 100)
        refresh.sample.update(fans)
        self.assertEqual(refresh.tick(1, 1.5, bytearray()), fans)
        self.assertFalse(refresh.locked)


class DiscoveryTests(unittest.TestCase):
    def test_passive_mode_exposes_no_serial_command(self) -> None:
        client = Mock()
        monitor.discovery(client, Mock(is_failure=False), 0, False)
        client.subscribe.assert_not_called()
        self.assertTrue(all("/button/" not in call.args[0] for call in client.publish.call_args_list))

    def test_scheduled_sensors_expire_after_interval_and_grace(self) -> None:
        client = Mock()
        monitor.discovery(client, Mock(is_failure=False), 300, True)
        client.subscribe.assert_called_once_with(monitor.REFRESH, qos=0)
        config = next(
            json.loads(call.args[1])
            for call in client.publish.call_args_list
            if call.args[0].endswith("/power_draw/config")
        )
        self.assertEqual(config["expire_after"], 360)
        self.assertEqual(config["availability_topic"], monitor.AVAILABILITY)
