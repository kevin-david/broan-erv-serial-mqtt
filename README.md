# Broan ERV Serial MQTT

Read Broan ERV telemetry over a Linux serial adapter and send it to Home Assistant through MQTT discovery. The bridge starts in receive-only mode.

## Hardware used

- ERV: Broan B160E75RS
- Wall controller: [Broan-NuTone VTTOUCHW touchscreen](https://broan-nutone.com/en-us/accessory/vttouchw)
- USB RS-485 adapter: DTECH DT-5019

## Start listening

Use a receive-only tap on the existing RS-485 wiring. Check the adapter pinout and follow the passive receiver validation before connecting. The serial settings are 38,400 baud, eight data bits, no parity and one stop bit. The account running the bridge needs read access to the serial device. [Broan passive receiver validation](https://github.com/babgvant/broan_erv_uart/blob/main/docs/validation.md#electrical-bench-procedure)

With Python 3.13 or newer and uv installed, copy the example MQTT config and set the broker URL. For authentication, set `MQTT_USERNAME` and `MQTT_PASSWORD` in that local file. Keep the file private. Use `mqtts://` for a broker that supports TLS.

```sh
install -m 600 mqtt.example.json mqtt.json
uv sync --locked
ls /dev/serial/by-id/
uv run --locked python monitor.py --config mqtt.json /dev/ttyUSB0
```

Replace `/dev/ttyUSB0` with the adapter's persistent path when one is available. Enable MQTT in Home Assistant and look for Broan ERV under the MQTT integration. For multiple bridges on one broker, give each serial bus its own device ID in the MQTT config. Set the optional `device` object fields `id`, `name`, `manufacturer` and `model` as needed. The ID determines the MQTT topics, client ID and Home Assistant entity unique IDs. By default it is `broan_` followed by the lowercase model, so matching models on one broker need explicit IDs. Changing the ID creates new Home Assistant entities.

With the touchscreen on its home screen, the bridge can see mode, intake temperature, controller temperature and humidity, and some diagnostics. The airflow adjustment screen exposes actual airflow and the last reported airflow targets. Telemetry depends on which registers the ERV and wall control exchange.

A [sample systemd unit](broan-erv-monitor.service.example) is included for passive operation. Adjust its user, file locations and serial path for the installation.

## Experimental active reads

Use this only on a setup where the receive-only baseline is working. For the DT-5019, stop the monitor and power down the ERV before moving the tap from RXD+ and RXD− (DB9 pins 3 and 4) to the shared RS-485 pair (DB9 pins 1 and 2). Match the polarity in the adapter manual, keep the wall controller connected and preserve the existing bus termination. Power the ERV back on, confirm the touchscreen works and start the monitor with the flag below. [DT-5019 wiring diagrams](https://www.dtechelectronics.com/uploadfile/downloads/DT-5019%20manual.pdf) The tested FTDI adapter used a 1 ms receive latency setting during active tests. Check that normal touchscreen operation continues under supervision before leaving polling enabled.

```sh
uv run --locked python monitor.py --config mqtt.json --enable-probes /dev/ttyUSB0
```

This adds a Refresh airflow and RPM button in Home Assistant. Add `--poll-interval 300` to request a sample roughly every five minutes. Each refresh reads supply and exhaust CFM, both fan speeds and ERV-reported watts in separate touchscreen handoff windows. The bridge waits for normal touchscreen exchanges after each read. If one reply is missed and those exchanges resume, the bridge continues and publishes the readings it received. Missing readings expire on their usual timer. Reads share a 60-second cooldown measured from the last transmission. This limits repeated bus traffic from manual presses or scheduled refreshes when the touchscreen and monitor share a bus.

Two of four four-register trials returned valid replies even with the request sent about 3 ms after the handoff ACK. In a five-register trial, bytes matching a touchscreen request appeared inside the reply and the checksum failed. These captures point to bus contention, so the bridge sends one register per request. A recovery lock stops its transmissions for the rest of the process. If a lock occurs, check the touchscreen and stop the monitor before attempting to recover the setup. Restarting the monitor clears its own lock and leaves the touchscreen's state to the hardware.

## Development

The tests require the `mosquitto` executable. The integration test starts its own broker on loopback and uses a Linux pseudoterminal in place of the USB adapter.

```sh
uv run --locked ruff format --check
uv run --locked ruff check
uv run --locked ty check --error-on-warning
uv run --locked python -m unittest -v
```

Protocol references include [Nathan Spitko's protocol notes](https://spitko.net/2025/08/08/Reverse-Engineering-an-ERV/), [the passive monitor register map](https://github.com/babgvant/broan_erv_uart/blob/main/docs/protocol.md) and [Kodey's register observations](https://community.home-assistant.io/t/venmar-vanee-broan-erv-hvac-controller-output/339770/90). Distributed under the [MIT license](LICENSE).
