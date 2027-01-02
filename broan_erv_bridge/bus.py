"""Coordinate reads and writes on the shared touchscreen bus."""

import os
import select
import time
from collections.abc import Iterable
from contextlib import nullcontext
from enum import StrEnum

from .config import PROBE_COOLDOWN_SECONDS, TargetSettings
from .control import MODE_MAX_AGE, PendingSettings, TimedOverride, plan_target_change
from .mqtt import MqttConnection, MqttSession
from .protocol import (
    FIELDS,
    HEADER_SIZE,
    MAX_TARGETS,
    MED_TARGETS,
    MODE_CODES,
    OVERRIDE_DURATION,
    PROBE_ORDER,
    REQUESTED_MODE,
    RUNNING_MODES,
    TARGETS,
    TRAILER_SIZE,
    Address,
    AirflowTargetsCfm,
    Command,
    DecodedFrame,
    FrameIndex,
    Measurements,
    Reading,
    Register,
    RequestedMode,
    override_write,
    probe_packet,
)


class RefreshStatus(StrEnum):
    READY = "Ready"
    COOLDOWN = "Probe cooldown"
    REFRESHED = "Refreshed"


SERIAL_WAIT = 0.1
HANDOFF_MIN_AGE = 0.005
HANDOFF_MAX_AGE = 0.008
# A target write takes 5.7 ms on the wire. The ERV ends the handoff after 13 to 17 ms.
WRITE_HANDOFF_MAX_AGE = 0.006
REFRESH_TIMEOUT = 10
REPLY_TIMEOUT = 0.5
RECOVERY_TIMEOUT = 3
RECOVERY_EXCHANGES = 3
PASSIVE_SAMPLE_MAX_AGE = 2
TARGET_READ_INTERVAL = 600
TARGET_REREAD_DELAY = 30


class BusController:
    """One request at a time, with a fresh touchscreen handoff for each one."""

    def __init__(self, limits: TargetSettings | None, connection: MqttConnection) -> None:
        self.connection = connection
        self.session: MqttSession | None = None
        self.override = TimedOverride()
        self.limits = limits
        self.next_target_read = float("inf")
        self.mode: Reading | None = None
        self.base_mode: Reading | None = None
        # There is no old base mode to clear before the first report.
        self.base_mode_at = float("inf")
        self.mode_at = self.last_sent = float("-inf")
        self.passive: dict[Register, tuple[float, Reading]] = {}
        self.pending: list[Register] = []
        self.retry: Register | None = None
        self.deadline = 0
        self.sent: float | None = None
        self.answered = False
        self.for_targets = False
        self.changes_cfm: AirflowTargetsCfm = {}
        self.target_writes: list[bytes] = []
        self.requested_mode: RequestedMode | None = None
        self.expected: Measurements = {}
        self.sample: Measurements = {}
        self.cancel_reason: str | None = None
        self.touch_reads = 0
        self.touch_pending = self.yielded = False
        self.handoff: float | None = None
        self.locked = False
        self.status: str | RefreshStatus = RefreshStatus.READY

    @property
    def writing(self) -> bool:
        return self.requested_mode is not None or bool(self.target_writes)

    @property
    def busy(self) -> bool:
        return self.writing or bool(self.pending)

    def finish_refresh(self, status: str | RefreshStatus) -> None:
        if any(self.sample.get(register) != self.expected[register] for register in MED_TARGETS if self.expected):
            status = f"{status}; MED not verified"
        if self.for_targets:
            print(f"ERV settings: {status}", flush=True)
        self.pending.clear()
        self.target_writes.clear()
        self.requested_mode = None
        self.sample.clear()
        self.changes_cfm = {}
        self.expected = {}
        self.for_targets = False
        self.cancel_reason = None
        self.sent = None
        self.status = status

    def cancel_refresh(self, reason: str) -> None:
        """Stop now, or after the touchscreen recovers from a request on the bus."""
        if self.sent is None:
            self.finish_refresh(reason)
        else:
            self.cancel_reason = reason

    def collect_sample(self) -> Measurements:
        sample = self.sample.copy()
        missing = [FIELDS[register].key for register in PROBE_ORDER if register not in sample]
        if missing:
            print(f"Refresh missing: {', '.join(sorted(missing))}", flush=True)
        if not missing:
            status = RefreshStatus.REFRESHED
        elif {Register.SUPPLY_AIRFLOW, Register.SUPPLY_FAN_SPEED} <= sample.keys():
            status = "Partial refresh; supply pair complete"
        elif sample:
            status = "Partial refresh; supply pair incomplete"
        else:
            status = "No readings; touchscreen recovered"
        self.finish_refresh(status)
        return sample

    def schedule_target_read(self, now: float) -> None:
        if self.limits is not None:
            self.next_target_read = min(self.next_target_read, now + TARGET_REREAD_DELAY)

    def read_timeout(self) -> float:
        if self.busy and self.sent is None and self.handoff is not None:
            until_send = self.handoff + HANDOFF_MIN_AGE - time.monotonic()
            if until_send > HANDOFF_MIN_AGE - HANDOFF_MAX_AGE:
                return max(0, until_send)
        return SERIAL_WAIT

    def discard_offline_commands(self) -> None:
        self.override.release()
        # MQTT can report online before the next connection callback.
        with self.connection.lock:
            if self.session is not None:
                self.session.pending = None
                if self.session.settings.order:
                    self.session.settings = PendingSettings()

    def override_seconds(self, now: float) -> int:
        if self.base_mode not in MODE_CODES or now - min(self.base_mode_at, self.mode_at) > MODE_MAX_AGE:
            return 0
        return self.override.duration(self.mode, now)

    def request_settings(self, now: float) -> None:
        """Consume override updates even while waiting to send a previous request."""
        ready = now - self.mode_at <= MODE_MAX_AGE and self.mode in RUNNING_MODES
        with self.connection.lock:
            session = self.session
            if session is None or session is not self.connection.session:
                return
            if session.released:
                self.override.release()
                session.released = False
            if session.pending is not None:
                self.override.command = session.pending
                session.pending = None
            if self.locked or self.busy:
                return
            settings = session.settings
            if not settings.order:
                if self.override_seconds(now):
                    self.requested_mode = RequestedMode.OVERRIDE
                elif not ready or now < self.next_target_read:
                    return
            elif settings.order[0] == Register.BASE_MODE:
                self.requested_mode = settings.pop_mode()
            else:
                self.changes_cfm = settings.pop_airflow_pair()
        self.for_targets = True
        if not ready:
            self.finish_refresh("Nothing changed; the ERV is not in a running mode")
        elif self.requested_mode is not None:
            self.start_reads((), now)
        else:
            self.next_target_read = now + TARGET_READ_INTERVAL
            self.start_reads(TARGETS, now)

    def start_reads(self, registers: Iterable[Register], now: float) -> None:
        self.pending = list(registers)
        self.sample.clear()
        self.retry = None
        self.deadline = now + REFRESH_TIMEOUT
        self.status = "Queued"

    def complete_targets(self, now: float) -> Measurements | None:
        sample = self.sample.copy()
        if self.writing:
            status = "No eligible handoff for a write"
        elif self.expected:
            if sample.keys() != self.expected.keys():
                status = "Targets written; not confirmed"
            elif sample != self.expected:
                status = "Targets differ from the requested values"
            else:
                status = "Targets confirmed"
        elif len(sample) != len(TARGETS):
            status = "Targets not changed; current values incomplete" if self.changes_cfm else "Targets partly read"
        elif self.limits is None or not self.changes_cfm:
            status = "Targets read"
        else:
            try:
                plan = plan_target_change(self.limits, sample, self.changes_cfm)
            except ValueError as error:
                status = f"Targets not changed; {error}"
            else:
                if plan.writes:
                    self.target_writes = plan.writes
                    self.expected = plan.expected
                    # Read all targets back, to find a reset of one that was not written.
                    self.start_reads(TARGETS, now)
                    return
                status = "Targets already set"
        # Only a change gets an early new read. An unreadable register must not cause a fast loop.
        if self.changes_cfm and len(sample) != len(TARGETS):
            self.schedule_target_read(now)
        self.finish_refresh(status)
        return sample

    def request_refresh(self, now: float) -> Measurements | None:
        if self.locked or self.busy:
            return
        if all(
            register in self.passive and now - self.passive[register][0] < PASSIVE_SAMPLE_MAX_AGE
            for register in PROBE_ORDER
        ):
            self.status = "Fresh touchscreen readings"
            return {register: self.passive[register][1] for register in PROBE_ORDER}
        elif now - self.last_sent < PROBE_COOLDOWN_SECONDS:
            self.status = RefreshStatus.COOLDOWN
        elif now - self.mode_at > MODE_MAX_AGE or self.mode not in RUNNING_MODES:
            self.status = "Waiting for a running mode"
        else:
            self.start_reads(PROBE_ORDER, now)

    def observe_frame(self, frame: bytes, now: float, report: DecodedFrame) -> None:
        decoded = report.readings
        target, sender = frame[FrameIndex.TARGET : FrameIndex.SENDER + 1]
        payload = frame[HEADER_SIZE:-TRAILER_SIZE]
        was_yielded = self.yielded
        self.yielded = sender == Address.TOUCHSCREEN and target == Address.ERV and payload == bytes((Command.RELEASE,))
        self.handoff = None
        if (sender == Address.PROBE or target == Address.PROBE) and (
            self.sent is None or sender != Address.ERV or target != Address.PROBE
        ):
            self.locked = True
            self.finish_refresh("Locked: probe address in use")
        if sender == Address.TOUCHSCREEN and target == Address.ERV and payload[:1] == bytes((Command.READ,)):
            self.touch_pending = True
        if sender == Address.TOUCHSCREEN and target == Address.ERV and payload[:1] == bytes((Command.WRITE,)):
            register = payload[1:3].hex()
            if register in TARGETS:
                print(f"Touchscreen wrote airflow targets: {payload.hex(' ')}", flush=True)
                self.schedule_target_read(now)
                # Do not overwrite a choice made on the touchscreen with older values.
                with self.connection.lock:
                    if self.connection.session is not None:
                        self.connection.session.settings = PendingSettings()
                if self.for_targets:
                    self.cancel_refresh("Targets changed on touchscreen; request canceled")
            elif register == OVERRIDE_DURATION:
                self.override.touchscreen_takeover()
            elif register == REQUESTED_MODE:
                if payload[1:] == RequestedMode.OVERRIDE.field():
                    self.override.touchscreen_takeover()
                print(f"Touchscreen wrote mode: {payload.hex(' ')}", flush=True)
                # Drop only a mode change. MED must still be restored after a MAX write.
                with self.connection.lock:
                    if self.connection.session is not None:
                        self.connection.session.settings.pop_mode()
                # The old base mode can be wrong until the next report.
                self.base_mode = None
                if self.requested_mode is not None and self.sent is None:
                    self.finish_refresh("Mode changed on touchscreen; request canceled")
        if sender == Address.ERV and target == Address.TOUCHSCREEN and payload[:1] == bytes((Command.REPLY,)):
            if self.touch_pending:
                self.touch_reads += 1
            self.touch_pending = False
            if Register.BASE_MODE in decoded:
                self.base_mode, self.base_mode_at = decoded[Register.BASE_MODE], now
            if report.remaining_seconds is not None:
                self.override.observe(report.remaining_seconds, now)
            mode = decoded.get(Register.ACTIVE_MODE)
            if mode is not None:
                if self.mode != mode:
                    self.passive.clear()
                    # Saved targets do not depend on the running mode.
                    if self.pending and not self.for_targets:
                        self.cancel_refresh("Mode changed; refresh canceled")
                self.mode, self.mode_at = mode, now
            for register, value in decoded.items():
                if register in PROBE_ORDER:
                    self.passive[register] = (now, value)
        if (
            self.sent is not None
            and sender == Address.ERV
            and target == Address.PROBE
            and now - self.sent <= REPLY_TIMEOUT
        ):
            if self.writing:
                self.answered = payload[:1] == bytes((Command.WRITE_ACK,))
            elif self.pending[0] in decoded:
                self.sample[self.pending[0]] = decoded[self.pending[0]]
                self.answered = True
        if (
            was_yielded
            and sender == Address.ERV
            and target == Address.TOUCHSCREEN
            and payload == bytes((Command.TAKE,))
            and not self.touch_pending
        ):
            self.handoff = now

    def advance_refresh(self, fd: int, now: float, buffer: bytearray) -> Measurements | None:
        if not self.busy:
            if self.status is RefreshStatus.COOLDOWN and now - self.last_sent >= PROBE_COOLDOWN_SECONDS:
                self.status = RefreshStatus.READY
            return
        if self.sent is not None:
            if (self.answered or now - self.sent >= REPLY_TIMEOUT) and self.touch_reads >= RECOVERY_EXCHANGES:
                self.sent = None
                if self.cancel_reason is not None:
                    self.finish_refresh(self.cancel_reason)
                    return
                if self.requested_mode is not None:
                    self.finish_refresh("Mode change accepted" if self.answered else "Mode change not acknowledged")
                    return
                if self.target_writes:
                    # Never resend a write. The reads that follow show whether it worked.
                    self.target_writes.pop(0)
                else:
                    register = self.pending.pop(0)
                    if not self.answered and self.retry is None:
                        self.retry = register
                        self.pending.append(register)
                    elif register == self.retry and self.answered:
                        print(f"Refresh recovered on retry: {FIELDS[register].key}", flush=True)
                if self.pending:
                    self.status = "Waiting for handoff"
                else:
                    return self.complete_targets(now) if self.for_targets else self.collect_sample()
            elif now - self.sent >= RECOVERY_TIMEOUT:
                self.locked = True
                self.finish_refresh("Locked: touchscreen did not recover")
            return
        if now >= self.deadline:
            if self.for_targets:
                return self.complete_targets(now)
            if self.sample:
                return self.collect_sample()
            self.finish_refresh("No eligible handoff")
            return
        seconds = 0
        if self.requested_mode is RequestedMode.OVERRIDE:
            seconds = self.override_seconds(now)
            if not seconds:
                self.finish_refresh("Override request superseded")
                return
        if self.requested_mode is not None and self.base_mode not in MODE_CODES:
            self.finish_refresh("Nothing changed; the ERV is in standby or its base mode is not known")
            return
        # MED must be restored after a MAX write, even if the ERV is now idle.
        restoring = len(self.target_writes) == 1 and not self.changes_cfm.keys().isdisjoint(MAX_TARGETS)
        if (
            self.handoff is None
            or (self.writing and not restoring and self.mode not in RUNNING_MODES)
            or now - self.mode_at > MODE_MAX_AGE
            or self.touch_reads < RECOVERY_EXCHANGES
            or self.touch_pending
            or buffer
            or time.monotonic() - self.handoff < HANDOFF_MIN_AGE
        ):
            return
        if self.requested_mode is not None:
            payload = override_write(seconds) if seconds else bytes([Command.WRITE]) + self.requested_mode.field()
        elif self.target_writes:
            payload = self.target_writes[0]
        else:
            payload = bytes((Command.READ,)) + bytes.fromhex(self.pending[0])
        packet = probe_packet(payload)
        try:
            # MQTT can supersede a prepared override right up to the nonblocking write.
            with self.connection.lock if seconds else nullcontext():
                if seconds and (
                    self.session is None
                    or self.session is not self.connection.session
                    or self.session.pending is not None
                ):
                    return
                # Include time spent waiting for the lock in the handoff window.
                max_age = WRITE_HANDOFF_MAX_AGE if self.writing else HANDOFF_MAX_AGE
                if select.select([fd], [], [], 0)[0] or time.monotonic() - self.handoff > max_age:
                    return
                written = os.write(fd, packet)
        except OSError:
            written = 0
        if written == len(packet):
            if self.writing:
                # MED must get its own time after a MAX write resets it.
                self.deadline = now + REFRESH_TIMEOUT
                self.status = "Writing settings"
            else:
                self.status = f"Reading {FIELDS[self.pending[0]].key.replace('_', ' ')}"
            self.sent = now
            if not self.for_targets:
                self.last_sent = now
            self.answered = False
            self.handoff = None
            self.touch_reads = 0
            if seconds:
                self.override.sent(seconds, now)
            return
        self.locked = True
        self.finish_refresh("Locked: serial write failed")
