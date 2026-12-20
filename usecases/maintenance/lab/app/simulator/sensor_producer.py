"""Sensor data simulator - produces readings to Confluent Kafka with JSON Schema Registry."""

import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer

from .config import (
    KAFKA_CONFIG,
    SCHEMA_REGISTRY_CONFIG,
    SENSOR_TOPIC,
    MACHINES,
    SENSOR_PROFILES,
)

ANOMALY_FILE = "/tmp/anomaly_target.json"

SENSOR_SCHEMA_STR = json.dumps({
    "type": "object",
    "properties": {
        "machine_id":  {"type": "string"},
        "sensor_type": {"type": "string"},
        "value":       {"type": "number"},
        "unit":        {"type": "string"},
        "timestamp":   {"type": "string"},
        "facility":    {"type": "string"},
    },
    "required": ["machine_id", "sensor_type", "value", "unit", "timestamp", "facility"],
})


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for {msg.key()}: {err}")


def load_anomaly_targets():
    """Return a list of active injection targets.

    Supports both the current list format and the legacy single-dict format.
    Each target is a dict with machine_id, sensor_type, start_time, intensity.
    """
    if not os.path.exists(ANOMALY_FILE):
        return []
    try:
        with open(ANOMALY_FILE, "r") as f:
            data = json.load(f)
    except (json.JSONDecodeError, IOError):
        return []
    if isinstance(data, list):
        return [t for t in data if isinstance(t, dict)]
    if isinstance(data, dict):
        return [data]
    return []


RAMP_DURATION_S = 20.0
TUMBLE_WINDOW_S = 10.0
def compute_anomaly_offset(anomaly, sensor_profile):
    elapsed = time.time() - anomaly["start_time"]
    intensity = float(anomaly["intensity"])
    n = RAMP_DURATION_S + TUMBLE_WINDOW_S + max(20.0, 40.0 / intensity)
    ramp_down = anomaly.setdefault("ramp_down_s", random.uniform(15.0, 25.0))

    if elapsed <= RAMP_DURATION_S:
        ramp = elapsed / RAMP_DURATION_S
    elif elapsed <= n:
        ramp = 1.0
    elif elapsed <= n + ramp_down:
        ramp = 1.0 - (elapsed - n) / ramp_down
    else:
        ramp = 0.0

    return ramp * intensity * sensor_profile["std"]


def _save_targets(targets: list) -> None:
    if not targets:
        try:
            os.remove(ANOMALY_FILE)
        except FileNotFoundError:
            pass
        return
    with open(ANOMALY_FILE, "w") as f:
        json.dump(targets, f)


def _expire_targets(targets: list) -> list:
    """Auto-clear injections that have run long enough to be detected.

    N = ramp + 1 window + intensity-scaled buffer. Higher intensity is
    detectable earlier in the ramp so it clears sooner.
    """
    now = time.time()
    active = []
    changed = False
    for t in targets:
        intensity = float(t.get("intensity", 3.0))
        ramp_down = t.get("ramp_down_s", 25.0)
        n = RAMP_DURATION_S + TUMBLE_WINDOW_S + max(20.0, 40.0 / intensity) + ramp_down
        if now - t.get("start_time", now) < n:
            active.append(t)
        else:
            changed = True
    if changed:
        _save_targets(active)
    return active


def sensor_to_dict(sensor, ctx):
    return sensor


def _producer_loop(state):
    """Inner loop. `state` is a dict with a `running` flag (see control_server).
    When running is False we sleep but don't emit anything, so the control
    server can flip the flag without restarting the process."""
    schema_registry_client = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
    json_serializer = JSONSerializer(
        SENSOR_SCHEMA_STR,
        schema_registry_client,
        to_dict=sensor_to_dict,
    )

    producer = Producer(KAFKA_CONFIG)
    drift = {(m, s): 0.0 for m in MACHINES for s in SENSOR_PROFILES}

    print(f"sensor producer ready. Topic '{SENSOR_TOPIC}'. Starts emitting "
          f"when state['running'] is True.")

    while True:
        if not state.get("running"):
            time.sleep(1)
            continue

        targets = _expire_targets(load_anomaly_targets())
        targets_by_key = {
            (t.get("machine_id"), t.get("sensor_type")): t for t in targets
        }

        for machine_id, machine_info in MACHINES.items():
            for sensor_type, profile in SENSOR_PROFILES.items():
                key = (machine_id, sensor_type)
                drift[key] += random.gauss(0, profile["std"] * 0.01)
                drift[key] *= 0.99

                value = random.gauss(profile["mean"], profile["std"]) + drift[key]

                t = targets_by_key.get((machine_id, sensor_type))
                if t:
                    value += compute_anomaly_offset(t, profile)

                message = {
                    "machine_id":  machine_id,
                    "sensor_type": sensor_type,
                    "value":       round(value, 4),
                    "unit":        profile["unit"],
                    "timestamp":   datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "facility":    machine_info["facility"],
                }

                try:
                    producer.produce(
                        SENSOR_TOPIC,
                        key=machine_id,
                        value=json_serializer(
                            message,
                            SerializationContext(SENSOR_TOPIC, MessageField.VALUE),
                        ),
                        callback=delivery_report,
                    )
                    state["sent"] = state.get("sent", 0) + 1
                except Exception as exc:
                    state["errors"] = state.get("errors", 0) + 1
                    print(f"produce error: {exc}")

        producer.poll(0)
        time.sleep(2)


def run_with_state(state):
    """Entry point for control_server — delegates to _producer_loop with
    graceful shutdown on KeyboardInterrupt."""
    try:
        _producer_loop(state)
    except KeyboardInterrupt:
        print("\nShutting down sensor producer...")


def run():
    """Legacy entry point — always-on producer (state["running"]=True)."""
    state = {"running": True, "sent": 0, "errors": 0}
    try:
        _producer_loop(state)
    except KeyboardInterrupt:
        print("\nShutting down sensor producer...")


if __name__ == "__main__":
    run()
