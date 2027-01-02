# Broan ERV Serial MQTT

Send telemetry from a Broan ERV to Home Assistant through MQTT discovery. The bridge runs on a Linux host with a USB serial/RS-485 adapter, since I already had that instead of a spare ESP32 with the required serial hardware.

## Tested hardware

- Broan B160E75RS ERV
- [Broan-NuTone VTTOUCHW touchscreen](https://broan-nutone.com/en-us/accessory/vttouchw)
- DTECH DT-5019 USB RS-485 adapter

The bridge listens to the two signal wires between the ERV and its wall controller. If your ERV has no compatible controller connected, there may be no traffic to capture. Active reads also depend on the controller's traffic.

The [Home Assistant community thread](https://community.home-assistant.io/t/venmar-vanee-broan-erv-hvac-controller-output/339770) reports success with a related ESPHome integration on the [Venmar A160H65RS HRV](https://community.home-assistant.io/t/venmar-vanee-broan-erv-hvac-controller-output/339770/84) and the [Venmar V160H75RT](https://community.home-assistant.io/t/venmar-vanee-broan-erv-hvac-controller-output/339770/100). Those reports cover the ESPHome integration. To check another model with this bridge, start with receive-only capture. See [Nathan Spitko's ESPHome project](https://github.com/nspitko/broan_erv_uart) and [Andy Van Til's fork with passive monitoring](https://github.com/babgvant/broan_erv_uart) for related hardware and protocol notes.

## Start listening

Connect the adapter's receive inputs in parallel with the controller's signal pair. On the DT-5019, use DB9 pins 3 and 4 and leave pins 1 and 2 disconnected. Check the polarity in the [adapter manual](https://www.dtechelectronics.com/uploadfile/downloads/DT-5019%20manual.pdf) and follow the [passive receiver bench procedure](https://github.com/babgvant/broan_erv_uart/blob/main/docs/validation.md#electrical-bench-procedure) before connecting the adapter. Keep the controller connected and keep the existing bus termination.

Install Python 3.13 or newer and uv. Copy the example settings file.

```sh
install -m 600 settings.example.toml settings.toml
uv sync --locked
ls /dev/serial/by-id/
```

Set `serial.port` in `settings.toml` to the adapter's path. Use a stable path under `/dev/serial/by-id/` if available. The bridge sets the port to 38,400 baud, eight data bits, no parity, and one stop bit. The service account needs read access to the port.

Set `mqtt.url` to the broker URL. Use `mqtts://` if the broker supports TLS. Set `mqtt.username` and `mqtt.password` if the broker requires them. Keep the file private. Give each bridge on the same broker a distinct `device.id`. Changing the ID creates new Home Assistant entities.

```sh
uv run --locked python -m broan_erv_bridge --config settings.toml
```

Enable MQTT in Home Assistant and look for the device under the MQTT integration. On the touchscreen home screen, the bridge can see the mode, intake temperature, controller temperature and humidity, and some diagnostics. Open the airflow adjustment screen to see actual airflow and the last reported airflow targets.

When upgrading, replace `python monitor.py` or `python -m broan_erv_bridge.bridge` with `python -m broan_erv_bridge`. Set `WorkingDirectory` to the release directory containing `broan_erv_bridge/`. Keep the existing `--config` path and reload systemd before restarting the service.

The [sample systemd unit](broan-erv-monitor.service.example) uses the same settings file. Adjust its user and paths for your installation.

## Experimental active reads

First confirm that receive-only capture works, if you have an applicable controller. Power down the ERV and unplug the serial adapter before moving any connections. Move the signal pair to DB9 pins 1 and 2 using the polarity in the adapter manual. Keep the wall controller connected and keep the existing termination. Power up the ERV and confirm that the touchscreen still works. The tested FTDI adapter used a 1 ms receive latency setting.

Set `polling.enabled = true` in `settings.toml` and restart the bridge. The service account now needs read and write access to the port. Use the **Refresh airflow and RPM** button in Home Assistant. Leave `polling.interval_seconds = 0` for manual refresh only. To poll every five minutes, set it to `300`. Check that the touchscreen still works while the bridge polls.

Each refresh reads supply airflow, exhaust airflow, both fan speeds, and ERV power. The bridge sends one request per touchscreen handoff and waits for normal touchscreen traffic before sending another request. It retries the first missed read once at the end of the refresh, within the same deadline, and publishes the values it received. A missing value expires on its usual timer. Manual and scheduled refreshes share a 60-second cooldown after the last request.

Two of four four-register trials returned valid replies when the request started about 3 ms after the handoff acknowledgement. A five-register trial failed its checksum and contained bytes that matched a touchscreen request. The captures suggest that the touchscreen and ERV sometimes transmit at the same time, thus, we stick to single register reads in this configuration.

If the bridge reports a recovery lock, it stops transmitting until it restarts. Stop the bridge and check the touchscreen before restarting it.

## Experimental controls

Get active reads working first. Then add a `[writable_targets]` table to `settings.toml` with the `lowest_cfm` and `highest_cfm` your ERV supports, and restart the bridge. Home Assistant gets six number controls: supply and exhaust for each mode, MIN, MED, and MAX. The two limits apply to all six. They replace the read-only target sensors. The table also adds a **Mode** select with MIN, MED, and MAX. Remove the table to go back to the sensors.

Each airflow request changes one level: MIN, MED, or MAX. The bridge first reads all six targets. It rejects a change that would break MIN ≤ MED ≤ MAX on either side, so to raise MED above the current MAX, raise MAX first. It skips the write if the ERV already has the value. It sends supply and exhaust together, as the touchscreen does, and never resends a write. It then reads all six targets back. The number in Home Assistant shows what the ERV reports. **Serial refresh status** shows whether the change was confirmed.

On the tested B160E75RS, a MAX write makes the ERV reset MED to 40% of the way from MIN to MAX on each side. This also happens without the touchscreen writing anything. The bridge writes MED again after each MAX change. If the bus fails between the two writes, MED can stay at the reset value, and the status says `MED not verified`.

A mode request writes the same setting as the touchscreen, once. The select shows the base mode that the ERV reports to the touchscreen about once a second, so check it to see whether the change worked. The override input does not change the base mode. It is blank in standby, and when the base mode has not been reported for 60 seconds. The bridge refuses a mode request while the ERV is idle or in standby, so it does not start an ERV that someone stopped. It writes a mode even if the ERV already has it. A mode change on the touchscreen cancels a mode request that is still waiting.

A target change on the touchscreen is logged and cancels requests that are waiting or in progress. An MQTT disconnect discards waiting requests. One that the bridge has already started can still finish. Do not send commands with the MQTT retain flag. The bridge ignores a retained command that the broker replays, but it applies one that arrives while the bridge is connected. While the ERV runs, the bridge reads the targets every 10 minutes. It reads them again within about 30 seconds after a touchscreen change, an unconfirmed write, or an MQTT reconnect.

MIN, MED, and MAX writes work on the tested unit. The one MIN change that we checked, MIN supply 35 to 36, did not move the other five targets. MIN exhaust changes are not tested. The ERV can ignore a write without an error. For a target, the old value stays and the status says that the targets differ. For a mode, the status can still say `Mode change accepted`, so check the select. We do not know how the ERV stores the targets, so avoid automations that change them often.

### Timed override

On the B160E75RS with VTTOUCHW and firmware 1.101.40, enable `timed_override = true` under `[polling]` with polling enabled. Publish a Unix stop time in seconds up to 24 hours ahead to `erv/<device id>/override_until`, without retention. For ongoing demand, send a stop time two minutes ahead every 15 seconds. Send `off` to end a bridge-controlled run early or `release` to yield to a relay without sending any serial command.

The bridge writes the duration and OVR together. Each run lasts at most 120 seconds. With 60 seconds or less remaining it extends the timer if the deadline calls for it. Cancellation restarts the timer at one second. Check Active mode and Override timer (register `0330`) for the actual result. A held contact reports 4294966. After a disconnect or restart the bridge lets an existing override expire and waits for fresh demand.

Keep the bridge and Home Assistant clocks in sync. The bridge uses its own clock to check the stop time. It starts OVR only when the base and active modes are both in MIN, MED or MAX and the timer reads zero. If the timer still reads zero five seconds after a start, the bridge waits for a new MQTT request before trying again. Starting, renewing and cancelling all require timer and mode reports no more than three seconds old. If a renewal or cancellation fails and the countdown no longer matches, the bridge yields control to avoid changing another controller's timer.

## Platform support

The serial protocol can run on other platforms. This bridge uses POSIX terminal settings and checks serial readiness through `select()` and I run it on Linux. [pySerial](https://pyserial.readthedocs.io/en/latest/pyserial_api.html) can open ports on Linux, macOS, and Windows. A port of this bridge would also need to handle readiness and exclusive access on the target OS and verify active-read timing on a real bus.

## Development

Install the `mosquitto` executable. The integration test starts a local broker and uses a Linux pseudoterminal as the serial port. Run these commands from the repository root.

```sh
uv run --locked ruff format --check
uv run --locked ruff check
uv run --locked ty check --error-on-warning
uv run --locked python check_types.py
uv run --locked python -m unittest -v
```

See [Nathan Spitko's protocol notes](https://spitko.net/2025/08/08/Reverse-Engineering-an-ERV/), [the passive monitor register map](https://github.com/babgvant/broan_erv_uart/blob/main/docs/protocol.md), and [Kodey's register observations](https://community.home-assistant.io/t/venmar-vanee-broan-erv-hvac-controller-output/339770/90) for protocol details.

Distributed under the [MIT license](LICENSE).
