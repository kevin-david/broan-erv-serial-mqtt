import json
import struct
import unittest
from unittest.mock import Mock, patch

import monitor


def reply(payload):
    body = bytes((1, 0x13, 0x10, 1, len(payload))) + payload
    return body + bytes(((1 - sum(body)) & 255, 4))


class ProtocolTests(unittest.TestCase):
    def test_power_reply(self):
        frame = bytes.fromhex("01 13 10 01 08 21 23 50 04 17 39 96 42 14 04")
        data = bytearray(frame[:7])
        self.assertEqual(list(monitor.frames(data)), [])
        data.extend(frame[7:])
        self.assertEqual([dict(monitor.readings(f)) for f in monitor.frames(data)],
                         [{"power_draw": 75.11}])

    def test_corrupt_footer_is_discarded(self):
        frame = reply(b"\x21\x23\x50\x04" + struct.pack("<f", 60.0))
        data = bytearray(frame[:-1] + b"\x02" + frame)
        self.assertEqual(list(monitor.frames(data)), [frame])

    def test_incomplete_record_discards_preceding_reading(self):
        frame = reply(b"\x21\x23\x50\x04" + struct.pack("<f", 60.0) + b"\x05\x10")
        self.assertEqual(list(monitor.readings(frame)), [])

    def test_negative_and_nonfinite_power_not_published(self):
        for watts in (-1.0, float("nan"), float("inf")):
            with self.subTest(watts=watts):
                frame = reply(b"\x21\x23\x50\x04" + struct.pack("<f", watts))
                self.assertEqual(list(monitor.readings(frame)), [])


class PollingTests(unittest.TestCase):
    def test_recovery_failure_blocks_further_reads(self):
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

    def test_missing_power_preserves_fan_readings_after_recovery(self):
        refresh = monitor.MeasurementRefresh()
        refresh.pending = [monitor.POWER_REGISTER]
        refresh.sent = 1.0
        refresh.touch_reads = 3
        fans = dict.fromkeys(list(monitor.PROBE_REGISTERS.values())[:-1], 100)
        refresh.sample.update(fans)
        self.assertEqual(refresh.tick(1, 1.5, bytearray()), fans)
        self.assertFalse(refresh.locked)


class DiscoveryTests(unittest.TestCase):
    def test_passive_mode_exposes_no_serial_command(self):
        client = Mock()
        monitor.discovery(client, Mock(is_failure=False), 0, False)
        client.subscribe.assert_not_called()
        self.assertTrue(all("/button/" not in call.args[0] for call in client.publish.call_args_list))

    def test_scheduled_sensors_expire_after_interval_and_grace(self):
        client = Mock()
        monitor.discovery(client, Mock(is_failure=False), 300, True)
        client.subscribe.assert_called_once_with(monitor.REFRESH, qos=0)
        config = next(json.loads(call.args[1]) for call in client.publish.call_args_list
                      if call.args[0].endswith("/power_draw/config"))
        self.assertEqual(config["expire_after"], 360)
        self.assertEqual(config["availability_topic"], monitor.AVAILABILITY)
