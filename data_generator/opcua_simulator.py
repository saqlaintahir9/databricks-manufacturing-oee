"""Synthetic OPC-UA-style telemetry generator for a 3-line bottling plant.

Emits realistic PLC tag events: cycle counts, motor current, alarms, and
scrap flags. Can write to:
  * stdout (default; pipe to anything)
  * a local file (--out)
  * a Databricks Volume path via the Databricks SDK (--emit-to volume)
  * a Kafka / Zerobus topic (--emit-to kafka)

Designed so anyone can run the full OEE pipeline end-to-end without owning
a real PLC.

Usage:
    python data_generator/opcua_simulator.py                          # stdout
    python data_generator/opcua_simulator.py --out events.jsonl
    python data_generator/opcua_simulator.py --emit-to volume \\
        --volume /Volumes/<catalog>/<schema>/inbound/plc/ --speed 2880x
    python data_generator/opcua_simulator.py --emit-to kafka \\
        --bootstrap localhost:9092 --topic plc.events

Each event is one JSON line. Fields:
    timestamp_utc : ISO 8601
    line_id       : line-1 / line-2 / line-3
    machine_id    : filler / capper / labeler / palletizer
    tag           : OPC-UA tag name (cycle_count, motor_current_A, ...)
    value         : numeric
    quality       : Good / Bad / Uncertain (OPC-UA quality codes)
    alarm_code    : null OR one of the defined alarm codes when active
    shift_id      : derived from timestamp
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import time
from dataclasses import dataclass, asdict, field
from datetime import datetime, timedelta, timezone
from typing import Optional


# ── Plant model ────────────────────────────────────────────────────────────

LINES = ["line-1", "line-2", "line-3"]
MACHINES = ["filler", "capper", "labeler", "palletizer"]

# Per-line ideal cycle time (seconds per unit). Realistic for a bottling plant.
IDEAL_CYCLE_S = {
    "line-1": 1.5,    # 40 bpm × 60s
    "line-2": 2.0,    # 30 bpm
    "line-3": 1.0,    # 60 bpm
}

# Alarm codes — drawn from canonical OPC-UA / ISA-95 alarm vocab.
ALARMS = {
    "A001": "Filler low pressure",
    "A002": "Capper torque out of range",
    "A003": "Label feed jam",
    "A004": "Palletizer arm fault",
    "A005": "Conveyor E-stop",
    "A006": "Vision system reject",
    "A007": "Material starvation upstream",
    "A008": "Bottle jam at outfeed",
    "A009": "Cap supply empty",
    "A010": "Scheduled changeover",
}
PLANNED_ALARMS = {"A010"}    # planned downtime

# Shift schedule (3-shift continuous).
SHIFTS = [
    ("A", 6,  14),
    ("B", 14, 22),
    ("C", 22, 30),   # wraps past midnight (30 = next-day 6am)
]


@dataclass
class LineState:
    line_id: str
    last_alarm: Optional[str] = None
    alarm_started_at: Optional[datetime] = None
    cycle_count: int = 0
    scrap_count: int = 0
    motor_baseline: float = 12.0      # amps
    drift: float = 0.0                 # gradual drift to simulate wear
    # Fractional accumulator — fixes the bug where lines with ideal_cycle > 1.0
    # (i.e., < 1 unit/sec) would round to 0 cycles every tick and produce nothing.
    fractional_cycles: float = 0.0
    fractional_scrap: float = 0.0


def current_shift(ts: datetime) -> str:
    h = ts.hour
    for shift_id, start, end in SHIFTS:
        if end > 24:
            if h >= start or h < (end - 24):
                return shift_id
        elif start <= h < end:
            return shift_id
    return "A"


def maybe_emit_alarm(state: LineState, now: datetime, rng: random.Random) -> Optional[str]:
    """Probabilistically trigger an unplanned alarm; clear after a realistic duration.
    Planned changeover (A010) fires once per shift.

    Tuning (post-2026-05-26 quickstart run):
    - Unplanned alarm probability: 0.0008/sec (down from 0.005). At 0.005, lines spend
      ~80% of time in alarm, which is unrealistic and crushes Performance to near-zero.
      0.0008/sec yields ~10-15% downtime, matching the 85-90% Availability that real
      world-class lines hit.
    - Clear time: tightened from 30-300s to 30-180s for unplanned (typical fast-fix).
    """
    # Clear existing alarm
    if state.last_alarm is not None and state.alarm_started_at is not None:
        elapsed = (now - state.alarm_started_at).total_seconds()
        unplanned = state.last_alarm not in PLANNED_ALARMS
        max_duration = 180 if unplanned else 900   # planned changeover ~15 min
        if elapsed > rng.uniform(30, max_duration):
            state.last_alarm = None
            state.alarm_started_at = None

    # Trigger new alarm? ~0.08% per second when no alarm is active
    if state.last_alarm is None and rng.random() < 0.0008:
        # Planned changeover triggers ~once per shift (uniform over hour boundaries)
        if now.minute == 0 and rng.random() < 0.15:
            state.last_alarm = "A010"
        else:
            unplanned = [a for a in ALARMS if a not in PLANNED_ALARMS]
            state.last_alarm = rng.choice(unplanned)
        state.alarm_started_at = now

    return state.last_alarm


def step_motor_current(state: LineState, rng: random.Random) -> float:
    # gentle drift + noise; spike if alarm active
    state.drift += rng.gauss(0, 0.02)
    state.drift = max(-2.0, min(2.0, state.drift))
    noise = rng.gauss(0, 0.4)
    base = state.motor_baseline + state.drift + noise
    if state.last_alarm:
        base += rng.uniform(2.5, 5.5)   # current spikes during faults
    return round(base, 2)


def generate_event_batch(states: dict, now: datetime, rng: random.Random) -> list[dict]:
    """Produce ~one event per line per second."""
    events = []
    for state in states.values():
        alarm = maybe_emit_alarm(state, now, rng)
        running = alarm is None
        shift_id = current_shift(now)

        if running:
            ideal = IDEAL_CYCLE_S[state.line_id]
            # Cycle completions in the last second (Poisson-ish around ideal rate).
            # Accumulate fractional rate so lines with rate < 1.0/sec still produce.
            expected = 1.0 / ideal
            state.fractional_cycles += max(0.0, rng.gauss(expected, expected * 0.15))
            this_second = int(state.fractional_cycles)
            state.fractional_cycles -= this_second
            state.cycle_count += this_second
            # Scrap (1.2% baseline) — also fractional to avoid rounding to 0
            state.fractional_scrap += this_second * 0.012
            scrap_this_second = int(state.fractional_scrap)
            state.fractional_scrap -= scrap_this_second
            state.scrap_count += scrap_this_second
            # cycle_count is the LINE-level counter (the filler's tag is canonical).
            # Earlier versions emitted it from a random machine each tick, which broke
            # the Silver `lag(cycle_count_cum)` window because each (line, machine)
            # partition saw a discontinuous series.
            events.append({
                "timestamp_utc": now.isoformat(),
                "line_id": state.line_id,
                "machine_id": "filler",
                "tag": "cycle_count",
                "value": state.cycle_count,
                "quality": "Good",
                "alarm_code": None,
                "shift_id": shift_id,
            })

        # motor current — always emitted
        events.append({
            "timestamp_utc": now.isoformat(),
            "line_id": state.line_id,
            "machine_id": "filler",
            "tag": "motor_current_A",
            "value": step_motor_current(state, rng),
            "quality": "Good" if running else "Uncertain",
            "alarm_code": alarm,
            "shift_id": shift_id,
        })

        # scrap count emitted on change
        if running and state.scrap_count and rng.random() < 0.1:
            events.append({
                "timestamp_utc": now.isoformat(),
                "line_id": state.line_id,
                "machine_id": "vision",
                "tag": "scrap_count",
                "value": state.scrap_count,
                "quality": "Good",
                "alarm_code": None,
                "shift_id": shift_id,
            })
    return events


# ── Emission targets ───────────────────────────────────────────────────────

def emit_stdout(events: list[dict]) -> None:
    for e in events:
        sys.stdout.write(json.dumps(e) + "\n")
    sys.stdout.flush()


def emit_file(path: str, events: list[dict]) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "a") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")


def emit_volume(volume_path: str, events: list[dict], rotate_every: int = 5000, _state={"buf": [], "fname_idx": 0}) -> None:
    """Write events to JSONL files in a Databricks Volume. Rotates files every N events."""
    _state["buf"].extend(events)
    if len(_state["buf"]) < rotate_every:
        return
    _state["fname_idx"] += 1
    ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    out_path = os.path.join(volume_path, f"plc-{ts}-{_state['fname_idx']:04d}.jsonl")
    with open(out_path, "w") as f:
        for e in _state["buf"]:
            f.write(json.dumps(e) + "\n")
    _state["buf"].clear()
    print(f"[wrote] {len(_state['buf'])} events → {out_path}", file=sys.stderr)


def emit_kafka(bootstrap: str, topic: str, events: list[dict]) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError:
        raise SystemExit("pip install kafka-python  # required for --emit-to kafka")
    if not hasattr(emit_kafka, "_producer"):
        emit_kafka._producer = KafkaProducer(
            bootstrap_servers=bootstrap.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    for e in events:
        emit_kafka._producer.send(topic, value=e)


# ── Driver ─────────────────────────────────────────────────────────────────

def parse_speed(s: str) -> float:
    """'2880x' → 2880.0 ; '1x' → 1.0 ; '0.5x' → 0.5."""
    s = s.strip().rstrip("x").rstrip("X")
    return float(s)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--speed", default="1x", help="Simulation speed multiplier (e.g. 2880x = 1 day in 30s)")
    p.add_argument("--duration", default="1d", help="Sim duration: '1h', '8h', '1d', '1w'")
    p.add_argument("--emit-to", choices=["stdout", "file", "volume", "kafka"], default="stdout")
    p.add_argument("--out", default=None, help="Path for --emit-to file")
    p.add_argument("--volume", default=None, help="Volume path for --emit-to volume")
    p.add_argument("--bootstrap", default=None, help="Kafka bootstrap servers")
    p.add_argument("--topic", default="plc.events", help="Kafka topic")
    args = p.parse_args()

    rng = random.Random(args.seed)
    states = {lid: LineState(line_id=lid) for lid in LINES}

    speed = parse_speed(args.speed)
    duration_s = {"h": 3600, "d": 86400, "w": 604800}[args.duration[-1]] * int(args.duration[:-1])
    sim_start = datetime.now(timezone.utc).replace(hour=6, minute=0, second=0, microsecond=0)
    sim_now = sim_start
    sim_end = sim_start + timedelta(seconds=duration_s)

    sleep_per_tick = max(0.0, 1.0 / speed)

    print(f"# Simulating {args.duration} of plant data at {args.speed} speed", file=sys.stderr)
    print(f"# sim window: {sim_start} → {sim_end}", file=sys.stderr)
    print(f"# emitting to: {args.emit_to}", file=sys.stderr)

    try:
        while sim_now < sim_end:
            events = generate_event_batch(states, sim_now, rng)
            if args.emit_to == "stdout":
                emit_stdout(events)
            elif args.emit_to == "file":
                emit_file(args.out or "plc_events.jsonl", events)
            elif args.emit_to == "volume":
                if not args.volume:
                    raise SystemExit("--volume required for --emit-to volume")
                emit_volume(args.volume, events)
            elif args.emit_to == "kafka":
                if not args.bootstrap:
                    raise SystemExit("--bootstrap required for --emit-to kafka")
                emit_kafka(args.bootstrap, args.topic, events)

            sim_now += timedelta(seconds=1)
            if sleep_per_tick > 0:
                time.sleep(sleep_per_tick)
    except KeyboardInterrupt:
        print("\n# interrupted", file=sys.stderr)

    print(f"# done — final cycle counts: {[s.cycle_count for s in states.values()]}", file=sys.stderr)
    print(f"# scrap counts: {[s.scrap_count for s in states.values()]}", file=sys.stderr)


if __name__ == "__main__":
    main()
