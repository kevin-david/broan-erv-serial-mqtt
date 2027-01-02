"""Start the bridge and drive its serial event loop."""

import argparse
import fcntl
import os
import queue
import select
import sys
import termios
import time
import tty
from contextlib import suppress
from pathlib import Path

import paho.mqtt.client as mqtt

from .bus import BusController
from .config import PROBE_COOLDOWN_SECONDS, DeviceSettings, PollingSettings, TargetSettings, load_settings
from .mqtt import MqttConnection, Publisher, create_client
from .protocol import BASE_MODE_EXPIRY, Address, decode_frame, extract_frames

# Positions in the termios attribute list.
CONTROL_FLAGS, INPUT_SPEED, OUTPUT_SPEED = 2, 4, 5
RX_BUFFER_SIZE = 4096
SERIAL_IDLE_TIMEOUT = 30
# After a longer stall, the bridge does not know when the bytes in the serial buffer arrived.
MAX_STALL = 0.001


class Options(argparse.Namespace):
    config: Path


def open_serial_port(port: str, *, writable: bool) -> int:
    access = os.O_RDWR if writable else os.O_RDONLY
    fd = os.open(port, access | os.O_NOCTTY | os.O_NONBLOCK)
    try:
        fcntl.ioctl(fd, termios.TIOCEXCL)
        attributes = termios.tcgetattr(fd)
        tty.cfmakeraw(attributes)
        attributes[CONTROL_FLAGS] = (attributes[CONTROL_FLAGS] | termios.CLOCAL) & ~termios.HUPCL
        attributes[INPUT_SPEED] = attributes[OUTPUT_SPEED] = termios.B38400
        termios.tcsetattr(fd, termios.TCSAFLUSH, attributes)
    except BaseException:
        os.close(fd)
        raise
    return fd


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m broan_erv_bridge", description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="Bridge settings TOML file")
    args = parser.parse_args(namespace=Options())
    try:
        settings, broker = load_settings(args.config)
    except (OSError, ValueError) as error:
        parser.error(f"cannot load settings from {args.config}: {error}")
    connection = MqttConnection()
    client = create_client(settings, broker, connection)
    fd = open_serial_port(settings.serial.port, writable=settings.polling.enabled)
    client.loop_start()
    run_bridge(client, fd, settings.device, settings.polling, connection, settings.writable_targets)


def run_bridge(
    client: mqtt.Client,
    fd: int,
    device: DeviceSettings,
    polling: PollingSettings,
    connection: MqttConnection,
    limits: TargetSettings | None,
) -> None:
    buffer = bytearray()
    controller = BusController(limits, connection)
    last_serial = last_wait = time.monotonic()
    next_poll = last_serial + PROBE_COOLDOWN_SECONDS if polling.interval_seconds else float("inf")
    publisher = Publisher(client, device)
    while True:
        now = time.monotonic()
        if now - last_serial > SERIAL_IDLE_TIMEOUT:
            if controller.locked:
                print("Serial polling locked and bus silent; monitor stopped", file=sys.stderr, flush=True)
                return
            raise RuntimeError("No valid Broan traffic in 30 seconds")
        if controller.session is not connection.session:
            controller.session = connection.session
            controller.override.release()
            publisher = Publisher(client, device)
            # A report made while MQTT was down did not reach the broker.
            controller.schedule_target_read(now)
        # Measurements get the next free slot, so target requests cannot hold them back.
        scheduled = not controller.busy and now >= max(next_poll, controller.last_sent + PROBE_COOLDOWN_SECONDS)
        if scheduled:
            next_poll = now + polling.interval_seconds
        if not client.is_connected():
            controller.discard_offline_commands()
        manual = False
        if not controller.busy and client.is_connected():
            with suppress(queue.Empty):
                manual = connection.refresh_requests.get_nowait()
        sample = None
        if (manual or scheduled) and client.is_connected():
            sample = controller.request_refresh(now)
            if scheduled:
                print(f"Scheduled airflow and RPM: {controller.status}", flush=True)
        if client.is_connected():
            controller.request_settings(now)
        sample = controller.advance_refresh(fd, time.monotonic(), buffer) or sample
        if sample is not None and client.is_connected():
            publisher.sample(sample, now)
        if polling.enabled and client.is_connected():
            publisher.status(controller.status)
        if now - controller.base_mode_at > BASE_MODE_EXPIRY and client.is_connected():
            controller.base_mode, controller.base_mode_at = None, now
            publisher.clear_base_mode()
        timeout = controller.read_timeout()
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
            decoded = decode_frame(frame)
            if polling.enabled:
                controller.observe_frame(decoded, now)
            if decoded.target == Address.PROBE:
                continue
            publisher.observe(decoded.readings, now)
        if stalled:
            controller.handoff = None


if __name__ == "__main__":
    main()
