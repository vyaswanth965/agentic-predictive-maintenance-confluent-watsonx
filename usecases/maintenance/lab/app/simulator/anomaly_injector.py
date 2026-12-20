"""Inject, list, remove, or clear anomalies for the sensor simulator.

Usage:
    python -m simulator.anomaly_injector compressor-01 vibration
    python -m simulator.anomaly_injector compressor-01 vibration --intensity 5.0
    python -m simulator.anomaly_injector --remove pump-03 vibration
    python -m simulator.anomaly_injector --list
    python -m simulator.anomaly_injector --clear

Multiple injections are supported. Re-injecting the same machine/sensor pair
replaces the existing entry (upsert).
"""

import argparse
import json
import os
import time

ANOMALY_FILE = "/tmp/anomaly_target.json"


def _load() -> list[dict]:
    if not os.path.exists(ANOMALY_FILE):
        return []
    try:
        with open(ANOMALY_FILE, "r") as f:
            data = json.load(f)
    except (json.JSONDecodeError, OSError):
        return []
    if isinstance(data, list):
        return [t for t in data if isinstance(t, dict)]
    if isinstance(data, dict):
        return [data]
    return []


def _save(targets: list[dict]) -> None:
    if not targets:
        if os.path.exists(ANOMALY_FILE):
            os.remove(ANOMALY_FILE)
        return
    with open(ANOMALY_FILE, "w") as f:
        json.dump(targets, f)


def inject_anomaly(machine_id: str, sensor_type: str, intensity: float = 3.0) -> None:
    targets = [
        t for t in _load()
        if not (t.get("machine_id") == machine_id and t.get("sensor_type") == sensor_type)
    ]
    targets.append({
        "machine_id":  machine_id,
        "sensor_type": sensor_type,
        "start_time":  time.time(),
        "intensity":   intensity,
    })
    _save(targets)
    print(f"Injected: {machine_id} / {sensor_type} (intensity={intensity}). "
          f"Ramps over ~20 s. {len(targets)} injection(s) active.")


def remove_anomaly(machine_id: str, sensor_type: str) -> None:
    before = _load()
    after = [
        t for t in before
        if not (t.get("machine_id") == machine_id and t.get("sensor_type") == sensor_type)
    ]
    _save(after)
    if len(after) < len(before):
        print(f"Removed: {machine_id} / {sensor_type}. {len(after)} remaining.")
    else:
        print(f"No active injection for {machine_id} / {sensor_type}.")


def clear_anomaly() -> None:
    targets = _load()
    _save([])
    print(f"Cleared {len(targets)} injection(s).")


def list_anomalies() -> None:
    targets = _load()
    if not targets:
        print("No active injections.")
        return
    print(f"{len(targets)} active injection(s):")
    for t in targets:
        elapsed = max(0, int(time.time() - t.get("start_time", time.time())))
        print(f"  - {t.get('machine_id')} / {t.get('sensor_type')} "
              f"(x{t.get('intensity')}, {elapsed}s ago)")


def main():
    p = argparse.ArgumentParser(description="Inject or clear sensor anomalies.")
    p.add_argument("machine_id", nargs="?")
    p.add_argument("sensor_type", nargs="?")
    p.add_argument("--intensity", type=float, default=3.0)
    p.add_argument("--clear", action="store_true", help="Remove all active injections")
    p.add_argument("--remove", action="store_true", help="Remove a single injection (needs machine_id sensor_type)")
    p.add_argument("--list", action="store_true", help="Print active injections")
    args = p.parse_args()

    if args.list:
        list_anomalies()
    elif args.clear:
        clear_anomaly()
    elif args.remove and args.machine_id and args.sensor_type:
        remove_anomaly(args.machine_id, args.sensor_type)
    elif args.machine_id and args.sensor_type:
        inject_anomaly(args.machine_id, args.sensor_type, args.intensity)
    else:
        p.error("Provide machine_id and sensor_type, or use --list / --clear / --remove.")


if __name__ == "__main__":
    main()
