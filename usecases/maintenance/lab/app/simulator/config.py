import os

from dotenv import load_dotenv

load_dotenv()

_auth_error_shown = False

def kafka_error_cb(err):
    """Suppress raw rdkafka log spam; print one clean message on auth failure."""
    global _auth_error_shown
    from confluent_kafka import KafkaError
    if err.code() == KafkaError._AUTHENTICATION and not _auth_error_shown:
        _auth_error_shown = True
        print(
            "\n[error] Confluent authentication failed.\n"
            "        Check CONFLUENT_API_KEY and CONFLUENT_API_SECRET in lab/.env\n"
            "        The key must be cluster-scoped (not Global) in Confluent Cloud.\n"
        )

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("CONFLUENT_BOOTSTRAP_SERVERS"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.getenv("CONFLUENT_API_KEY"),
    "sasl.password": os.getenv("CONFLUENT_API_SECRET"),
    "log_level": 0,
    "error_cb": kafka_error_cb,
}

SCHEMA_REGISTRY_CONFIG = {
    "url": os.getenv("CONFLUENT_SCHEMA_REGISTRY_URL"),
    "basic.auth.user.info": "{}:{}".format(
        os.getenv("CONFLUENT_SR_API_KEY", ""),
        os.getenv("CONFLUENT_SR_API_SECRET", ""),
    ),
}

SENSOR_TOPIC = "sensor-readings"
ALERTS_TOPIC = "equipment-alerts"

MACHINES = {
    "compressor-01": {"facility": "plant-north", "criticality": "high"},
    "compressor-02": {"facility": "plant-north", "criticality": "medium"},
    "pump-03":       {"facility": "plant-south", "criticality": "high"},
    "turbine-04":    {"facility": "plant-south", "criticality": "critical"},
}

SENSOR_PROFILES = {
    "temperature": {"mean": 72.0,  "std": 2.0, "unit": "celsius"},
    "vibration":   {"mean": 3.5,   "std": 0.5, "unit": "mm/s"},
    "pressure":    {"mean": 150.0, "std": 5.0, "unit": "psi"},
}
