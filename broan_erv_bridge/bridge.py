"""Start the bridge and drive its serial event loop."""

import fcntl
import os
import queue
import select
import sys
import termios
import time
import tty
from contextlib import suppress

import paho.mqtt.client as mqtt

from .bus import BusController
from .config import PROBE_COOLDOWN_SECONDS, DeviceSettings, TargetSettings, load_settings
from .mqtt import MqttConnection, Publisher, create_client
from .protocol import BASE_MODE_EXPIRY, Address, FrameIndex, decode_readings, extract_frames

RX_BUFFER_SIZE = 4096
SERIAL_IDLE_TIMEOUT = 30
# After a longer stall, the bridge does not know when the bytes in the serial buffer arrived.
MAX_STALL = 0.001


def main() -> None:
    settings, broker = load_settings()
    probes_enabled = settings.polling.enabled
    requests: queue.Queue[bool] = queue.Queue(maxsize=1)
    connection = MqttConnection()
    client = create_client(settings, broker, requests, connection)
    access = os.O_RDWR if probes_enabled else os.O_RDONLY
    fd = os.open(settings.serial.port, access | os.O_NOCTTY | os.O_NONBLOCK)
    fcntl.ioctl(fd, termios.TIOCEXCL)
    tty.setraw(fd)
    attributes = termios.tcgetattr(fd)
    attributes[2] = (attributes[2] | termios.CLOCAL) & ~termios.HUPCL
    attributes[4] = attributes[5] = termios.B38400
    termios.tcsetattr(fd, termios.TCSANOW, attributes)
    client.loop_start()
    run_bridge(
        client,
        fd,
        settings.device,
        probes_enabled,
        settings.polling.interval_seconds,
        requests,
        connection,
        settings.writable_targets,
    )


def run_bridge(
    client: mqtt.Client,
    fd: int,
    device: DeviceSettings,
    probes_enabled: bool,
    poll_interval: int,
    requests: queue.Queue[bool],
    connection: MqttConnection,
    limits: TargetSettings | None,
) -> None:
    buffer = bytearray()
    controller = BusController(limits, connection)
    last_serial = last_wait = time.monotonic()
    next_poll = last_serial + PROBE_COOLDOWN_SECONDS if poll_interval else float("inf")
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
            next_poll = now + poll_interval
        if not client.is_connected():
            controller.discard_offline_commands()
        manual = False
        if not controller.busy and client.is_connected():
            with suppress(queue.Empty):
                manual = requests.get_nowait()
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
        if probes_enabled and client.is_connected():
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
            decoded = decode_readings(frame)
            if probes_enabled:
                controller.observe_frame(frame, now, decoded)
            if frame[FrameIndex.TARGET] == Address.PROBE:
                continue
            publisher.observe(decoded.readings, now)
        if stalled:
            controller.handoff = None


if __name__ == "__main__":
    main()
