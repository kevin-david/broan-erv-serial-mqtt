"""Plan airflow and mode changes and track ownership of timed overrides."""

import math
import re
from enum import Enum, auto

import msgspec

from .config import DeviceSettings, TargetSettings
from .protocol import (
    FIELDS,
    MAX_TARGETS,
    MED_TARGETS,
    MODE_CODES,
    SECONDS_PER_DAY,
    TARGET_BY_KEY,
    TARGET_PAIRS,
    ActiveMode,
    AirflowTargetsCfm,
    Measurements,
    Reading,
    Register,
    RequestedMode,
    airflow_write,
)

MODE_MAX_AGE = 3
MAX_OVERRIDE_SECONDS = 120
CANCEL_SECONDS = 1  # The ERV returns to base mode when this short timer expires.
RENEW_AT_SECONDS = 60
TIMER_TOLERANCE_SECONDS = 4
WRITE_SETTLE_SECONDS = 5


class TargetPlan(msgspec.Struct, frozen=True):
    writes: list[bytes]
    # The ERV must report these values for all six targets after the writes.
    expected: Measurements


def check_target_limits(limits: TargetSettings, register: Register, cfm: float) -> None:
    if not limits.lowest_cfm <= cfm <= limits.highest_cfm:
        raise ValueError(f"{FIELDS[register].name} {cfm} is outside {limits.lowest_cfm}-{limits.highest_cfm} CFM")


def plan_target_change(limits: TargetSettings, current: Measurements, changes_cfm: AirflowTargetsCfm) -> TargetPlan:
    """Plan the writes for one changed level."""
    desired = {register: float(value) for register, value in (current | changes_cfm).items()}
    for side in zip(*TARGET_PAIRS, strict=True):
        low, medium, high = (desired[register] for register in side)
        if not low <= medium <= high:
            raise ValueError("keep MIN <= MED <= MAX")
    pairs = [pair for pair in TARGET_PAIRS if any(desired[register] != current[register] for register in pair)]
    # On the B160E75RS, a MAX write resets MED to 40% of the way from MIN to MAX.
    # It does not change MIN or the other MAX side. A MIN write changes no other target.
    if pairs == [MAX_TARGETS]:
        pairs.append(MED_TARGETS)
    writes: list[bytes] = []
    for pair in pairs:
        for register in pair:
            check_target_limits(limits, register, desired[register])
        writes.append(airflow_write(pair, desired))
    return TargetPlan(writes, {**desired})


class OverrideAction(Enum):
    OFF = auto()
    RELEASE = auto()


class OverrideDeadline(msgspec.Struct, frozen=True):
    until: float


type OverrideCommand = OverrideDeadline | OverrideAction


def parse_override(payload: bytes, now: float, epoch: float) -> OverrideCommand:
    if payload == b"release":
        return OverrideAction.RELEASE
    if payload == b"off":
        return OverrideAction.OFF
    if re.fullmatch(rb"[0-9]{10}", payload) and 0 < (seconds := int(payload) - epoch) <= SECONDS_PER_DAY:
        return OverrideDeadline(now + seconds)
    raise ValueError("Expected a future Unix timestamp within one day, off or release")


class PendingSettings:
    """Keep the first request's place when a newer value arrives for the same setting."""

    def __init__(self) -> None:
        self.mode: RequestedMode | None = None
        self.targets_cfm: AirflowTargetsCfm = {}
        self.order: list[Register] = []

    def queue(self, device: DeviceSettings, limits: TargetSettings, topic: str, payload: bytes) -> None:
        if topic == device.mode_topic:
            mode = payload.decode()
            if mode not in MODE_CODES:
                raise ValueError(f"unknown mode {mode}")
            self.mode = MODE_CODES[mode]
            register = Register.BASE_MODE
        else:
            register = next((reg for key, reg in TARGET_BY_KEY.items() if device.target_topic(key) == topic), None)
            if register is None:
                raise ValueError(f"unknown target {topic}")
            cfm = int(payload)
            check_target_limits(limits, register, cfm)
            self.targets_cfm[register] = cfm
        if register not in self.order:
            self.order.append(register)

    def pop_mode(self) -> RequestedMode | None:
        mode = self.mode
        if mode is not None:
            self.order.remove(Register.BASE_MODE)
            self.mode = None
        return mode

    def pop_airflow_pair(self) -> AirflowTargetsCfm:
        pair = next(pair for pair in TARGET_PAIRS if self.order[0] in pair)
        changes = {reg: self.targets_cfm.pop(reg) for reg in pair if reg in self.targets_cfm}
        for register in changes:
            self.order.remove(register)
        return changes


class TimedOverride:
    """Only control a timer we started. A relay or wall control can take over."""

    def __init__(self) -> None:
        self.command: OverrideCommand = OverrideAction.RELEASE
        self.owned_until = self.retry_at = 0.0
        self.remaining = 0
        self.reported = float("-inf")

    def release(self) -> None:
        self.command = OverrideAction.RELEASE
        self.owned_until = 0

    def touchscreen_takeover(self) -> None:
        self.release()
        # A zero reported before a touchscreen takeover cannot authorize a new start.
        self.reported = float("-inf")

    def observe(self, remaining: int, now: float) -> None:
        previous = self.remaining
        self.remaining, self.reported = remaining, now
        drift = abs(now + remaining - self.owned_until)
        # A confirmed timer can expire a few seconds before our estimate.
        expected_expiry = previous > 0 and drift <= TIMER_TOLERANCE_SECONDS
        if not remaining and self.retry_at <= now < self.owned_until and not expected_expiry:
            self.release()
            return
        if remaining > MAX_OVERRIDE_SECONDS or (
            now >= self.retry_at and (not remaining or drift > TIMER_TOLERANCE_SECONDS)
        ):
            self.owned_until = 0

    def duration(self, mode: Reading | None, now: float) -> int:
        if self.reported < self.retry_at or now - self.reported > MODE_MAX_AGE:
            return 0
        if self.command is OverrideAction.RELEASE:
            return 0
        owned = mode == ActiveMode.OVERRIDE and self.owned_until > now
        if self.command is OverrideAction.OFF or self.command.until <= now:
            return CANCEL_SECONDS if owned and self.remaining > CANCEL_SECONDS else 0
        seconds = min(MAX_OVERRIDE_SECONDS, math.ceil(self.command.until - now))
        if owned:
            if seconds < self.remaining - TIMER_TOLERANCE_SECONDS:
                return seconds
            if self.remaining > RENEW_AT_SECONDS or seconds <= self.remaining + TIMER_TOLERANCE_SECONDS:
                return 0
        elif mode not in MODE_CODES or self.remaining:
            return 0
        return seconds if seconds > CANCEL_SECONDS else 0

    def sent(self, seconds: int, now: float) -> None:
        self.owned_until = now + seconds
        self.retry_at = now + WRITE_SETTLE_SECONDS
        print(f"OVR requested {seconds}s, previous countdown {self.remaining}s", flush=True)
