"""Broan registers, wire formats and frame decoding."""

import math
import struct
from collections.abc import Iterator
from enum import IntEnum, StrEnum

import msgspec

type Reading = str | int | float


class RegisterField(msgspec.Struct, frozen=True):
    name: str
    key: str
    unit: str | None
    expiry: int | None


class Address(IntEnum):
    ERV = 0x10
    TOUCHSCREEN = 0x12
    PROBE = 0x13


class Command(IntEnum):
    RELEASE = 0x04
    TAKE = 0x05
    READ = 0x20
    REPLY = 0x21
    WRITE = 0x40
    WRITE_ACK = 0x41


class FrameMarker(IntEnum):
    SYNC = 0x01
    END = 0x04


class FrameIndex(IntEnum):
    TARGET = 1
    SENDER = 2
    MARKER = 3
    PAYLOAD_LENGTH = 4


BYTE_MASK = 0xFF
MIN_SCALAR = -100
MAX_SCALAR = 1000
MAX_HUMIDITY_PERCENT = 100
HEADER_SIZE = 5
TRAILER_SIZE = 2
FRAME_OVERHEAD = HEADER_SIZE + TRAILER_SIZE
COMMAND_SIZE = 1
REGISTER_CODE_SIZE = 2
REGISTER_LENGTH_SIZE = 1
REGISTER_HEADER_SIZE = REGISTER_CODE_SIZE + REGISTER_LENGTH_SIZE
SCALAR_SIZE = 4
SECONDS_PER_DAY = 86400
NO_WARNING = 0xFFFFFFFF
BASE_MODE_EXPIRY = 60


class Register(StrEnum):
    SUPPLY_AIRFLOW = "0510"
    EXHAUST_AIRFLOW = "0610"
    SUPPLY_FAN_SPEED = "0310"
    EXHAUST_FAN_SPEED = "0410"
    POWER = "2350"
    BASE_MODE = "0220"
    ACTIVE_MODE = "0720"
    COUNTDOWN = "0330"
    TOUCHSCREEN_HUMIDITY = "0450"
    FILTER_LIFE = "0830"
    UPTIME = "1400"
    WARNING = "1a00"
    INTAKE_TEMPERATURE = "01e0"
    MED_SUPPLY_TARGET = "0622"
    MED_EXHAUST_TARGET = "0822"
    MIN_SUPPLY_TARGET = "0a50"
    MIN_EXHAUST_TARGET = "0b50"
    MAX_SUPPLY_TARGET = "0e50"
    MAX_EXHAUST_TARGET = "0f50"
    TOUCHSCREEN_TEMPERATURE = "0550"


type Measurements = dict[Register, Reading]
type AirflowTargetsCfm = dict[Register, int]


FAN_SPEED = (Register.SUPPLY_FAN_SPEED, Register.EXHAUST_FAN_SPEED)
PROBE_ORDER = (Register.SUPPLY_AIRFLOW, Register.EXHAUST_AIRFLOW, *FAN_SPEED, Register.POWER)


class ActiveMode(StrEnum):
    IDLE = "Idle"
    MIN = "MIN"
    MAX = "MAX"
    TURBO = "Turbo"
    MED = "MED"
    OVERRIDE = "Override"


class RequestedMode(IntEnum):
    OVERRIDE = 2
    MIN = 9
    MAX = 10
    MED = 11

    def field(self) -> bytes:
        value = bytes([self])
        return bytes.fromhex(REQUESTED_MODE) + bytes([len(value)]) + value


MODE_CODES = {mode.name: mode for mode in (RequestedMode.MIN, RequestedMode.MED, RequestedMode.MAX)}
RUNNING_MODES = frozenset((*MODE_CODES, ActiveMode.OVERRIDE))
MODE = {
    0: ActiveMode.IDLE,
    1: ActiveMode.MIN,
    2: ActiveMode.MAX,
    3: ActiveMode.TURBO,
    4: ActiveMode.MED,
    5: ActiveMode.OVERRIDE,
}
BASE_MODE = {1: "Standby", **{code: name for name, code in MODE_CODES.items()}}
# The touchscreen mode is written here. The ERV reports the result as the base mode.
REQUESTED_MODE = "0020"
MODE_OPTIONS = {Register.BASE_MODE: BASE_MODE, Register.ACTIVE_MODE: MODE}
FIELDS: dict[Register, RegisterField] = {
    Register.INTAKE_TEMPERATURE: RegisterField("Intake temperature", "intake_temperature", "°C", 60),
    Register.SUPPLY_AIRFLOW: RegisterField("Supply airflow", "supply_airflow", "CFM", 60),
    Register.EXHAUST_AIRFLOW: RegisterField("Exhaust airflow", "exhaust_airflow", "CFM", 60),
    Register.SUPPLY_FAN_SPEED: RegisterField("Supply fan speed", "supply_fan_speed", "rpm", 60),
    Register.EXHAUST_FAN_SPEED: RegisterField("Exhaust fan speed", "exhaust_fan_speed", "rpm", 60),
    Register.POWER: RegisterField("Power draw", "power_draw", "W", 60),
    Register.MED_SUPPLY_TARGET: RegisterField("MED supply target", "med_supply_target", "CFM", None),
    Register.MED_EXHAUST_TARGET: RegisterField("MED exhaust target", "med_exhaust_target", "CFM", None),
    Register.MIN_SUPPLY_TARGET: RegisterField("MIN supply target", "min_supply_target", "CFM", None),
    Register.MIN_EXHAUST_TARGET: RegisterField("MIN exhaust target", "min_exhaust_target", "CFM", None),
    Register.MAX_SUPPLY_TARGET: RegisterField("MAX supply target", "max_supply_target", "CFM", None),
    Register.MAX_EXHAUST_TARGET: RegisterField("MAX exhaust target", "max_exhaust_target", "CFM", None),
    Register.BASE_MODE: RegisterField("Base mode", "base_mode", None, BASE_MODE_EXPIRY),
    Register.COUNTDOWN: RegisterField("Override timer", "override_timer", "s", 20),
    Register.ACTIVE_MODE: RegisterField("Active mode", "active_mode", None, 60),
    Register.TOUCHSCREEN_HUMIDITY: RegisterField("Touchscreen humidity", "touchscreen_humidity", "%", 90),
    Register.TOUCHSCREEN_TEMPERATURE: RegisterField("Touchscreen temperature", "touchscreen_temperature", "°C", 90),
    Register.FILTER_LIFE: RegisterField("Filter reminder countdown", "filter_countdown", "d", 90),
    Register.UPTIME: RegisterField("Uptime", "uptime", "s", 90),
    Register.WARNING: RegisterField("Warning code", "warning_code", None, 60),
}
# The touchscreen writes supply and exhaust together, in this order.
MED_TARGETS = (Register.MED_SUPPLY_TARGET, Register.MED_EXHAUST_TARGET)
MAX_TARGETS = (Register.MAX_SUPPLY_TARGET, Register.MAX_EXHAUST_TARGET)
TARGET_PAIRS = (
    (Register.MIN_SUPPLY_TARGET, Register.MIN_EXHAUST_TARGET),
    MED_TARGETS,
    MAX_TARGETS,
)
TARGETS = tuple(register for pair in TARGET_PAIRS for register in pair)
TARGET_BY_KEY = {FIELDS[register].key: register for register in TARGETS}
TOUCHSCREEN_READINGS = {Register.TOUCHSCREEN_HUMIDITY, Register.TOUCHSCREEN_TEMPERATURE}


def checksum(body: bytes) -> int:
    # The sum including the checksum must equal 1 modulo 256.
    return (1 - sum(body)) & BYTE_MASK


def extract_frames(buffer: bytearray) -> Iterator[bytes]:
    while len(buffer) >= FRAME_OVERHEAD:
        if buffer[0] != FrameMarker.SYNC or buffer[FrameIndex.MARKER] != FrameMarker.SYNC:
            del buffer[0]
            continue
        end = buffer[FrameIndex.PAYLOAD_LENGTH] + FRAME_OVERHEAD
        if len(buffer) < end:
            return
        frame = bytes(buffer[:end])
        if frame[-1] != FrameMarker.END or checksum(frame[:-TRAILER_SIZE]) != frame[-TRAILER_SIZE]:
            del buffer[0]
            continue
        del buffer[:end]
        yield frame


class DecodedFrame(msgspec.Struct):
    target: int
    sender: int
    payload: bytes
    readings: Measurements = {}
    remaining_seconds: int | None = None

    @property
    def command(self) -> int | None:
        if not self.payload:
            return None
        command = self.payload[0]
        # A handoff must be a standalone command.
        if command in (Command.RELEASE, Command.TAKE) and len(self.payload) != COMMAND_SIZE:
            return None
        return command

    @property
    def from_touchscreen(self) -> bool:
        return self.sender == Address.TOUCHSCREEN and self.target == Address.ERV

    @property
    def write_register(self) -> str:
        return self.payload[COMMAND_SIZE : COMMAND_SIZE + REGISTER_CODE_SIZE].hex()

    @property
    def requests_override(self) -> bool:
        return self.payload == mode_write(RequestedMode.OVERRIDE)


def decode_frame(frame: bytes) -> DecodedFrame:
    payload = frame[HEADER_SIZE:-TRAILER_SIZE]
    decoded = DecodedFrame(frame[FrameIndex.TARGET], frame[FrameIndex.SENDER], payload)
    touchscreen_write = decoded.from_touchscreen and decoded.command == Command.WRITE
    erv_reply = decoded.sender == Address.ERV and decoded.command == Command.REPLY
    if not (touchscreen_write or erv_reply):
        return decoded
    cursor = COMMAND_SIZE
    while cursor + REGISTER_HEADER_SIZE <= len(payload):
        code_end = cursor + REGISTER_CODE_SIZE
        register_code = payload[cursor:code_end].hex()
        length = payload[code_end]
        value_start = cursor + REGISTER_HEADER_SIZE
        end = value_start + length
        if end > len(payload):
            break
        raw = payload[value_start:end]
        cursor = end
        try:
            register = Register(register_code)
        except ValueError:
            continue
        if (register in TOUCHSCREEN_READINGS) != touchscreen_write:
            continue
        if register in (Register.BASE_MODE, Register.ACTIVE_MODE) and length in (1, SCALAR_SIZE):
            code = int.from_bytes(raw, "little")
            value = MODE_OPTIONS[register].get(code, "Unknown")
        elif register == Register.COUNTDOWN and length == SCALAR_SIZE:
            decoded.remaining_seconds = int.from_bytes(raw, "little")
            value = decoded.remaining_seconds
        elif register in (Register.FILTER_LIFE, Register.UPTIME, Register.WARNING) and length == SCALAR_SIZE:
            count = int.from_bytes(raw, "little")
            if register == Register.FILTER_LIFE:
                value = round(count / SECONDS_PER_DAY, 2)
            elif register == Register.UPTIME:
                value = count
            else:
                value = "OK" if count == NO_WARNING else f"W{count}"
        elif FIELDS[register].unit is not None and length == SCALAR_SIZE:
            (decoded_float,) = struct.unpack("<f", raw)
            if register in FAN_SPEED or register == Register.POWER:
                if not math.isfinite(decoded_float) or decoded_float < 0:
                    continue
            elif not (MIN_SCALAR < decoded_float < MAX_SCALAR):
                continue
            if register == Register.TOUCHSCREEN_HUMIDITY and not 0 <= decoded_float <= MAX_HUMIDITY_PERCENT:
                continue
            value = round(decoded_float, 2)
        else:
            continue
        decoded.readings[register] = value
    if cursor != len(payload):
        decoded.readings.clear()
        decoded.remaining_seconds = None
    return decoded


OVERRIDE_DURATION = "0122"


def mode_write(mode: RequestedMode) -> bytes:
    return bytes([Command.WRITE]) + mode.field()


def register_read(register: Register) -> bytes:
    return bytes([Command.READ]) + bytes.fromhex(register)


def override_write(seconds: int) -> bytes:
    duration = bytes.fromhex(OVERRIDE_DURATION) + bytes([SCALAR_SIZE]) + seconds.to_bytes(SCALAR_SIZE, "little")
    return bytes([Command.WRITE]) + duration + RequestedMode.OVERRIDE.field()


def probe_packet(payload: bytes) -> bytes:
    request = bytes((FrameMarker.SYNC, Address.ERV, Address.PROBE, FrameMarker.SYNC, len(payload))) + payload
    return request + bytes((checksum(request), FrameMarker.END))


def airflow_write(pair: tuple[Register, Register], desired: dict[Register, float]) -> bytes:
    payload = bytes((Command.WRITE,))
    for register in pair:
        payload += bytes.fromhex(register) + bytes((SCALAR_SIZE,)) + struct.pack("<f", desired[register])
    return payload
