"""Send a fixed set of test events to Kafka, to verify the Spark job without the dataset.

Used for issues #9 and #10. Run the phases in this order and check the tables in
docs/verification.md after each one:

    python tests/integration/verify_stream.py A     # valid, alert and invalid events
    python tests/integration/verify_stream.py DUPS  # resend 10 events: no new rows
    python tests/integration/verify_stream.py B     # move the watermark: closes day 2015-07-01
    python tests/integration/verify_stream.py C     # 5 new readings (use after a restart)

Needs `make up`, `make topics`, `make db-init` and the streaming service running.
Kafka is reached from the host on localhost:29092.
"""

import json
import os
import sys
import uuid
from datetime import UTC, datetime, timedelta

from kafka import KafkaProducer

DAY0 = datetime(2015, 7, 1, tzinfo=UTC)
FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def event(machine, hour, **changes):
    """One valid reading for `machine` at DAY0 + `hour` hours. `changes` overrides any field."""
    e = {
        "event_id": str(uuid.uuid4()),
        "event_type": "reading",
        "machine_id": machine,
        "event_time": (DAY0 + timedelta(hours=hour)).strftime(FORMAT),
        "ingest_time": datetime.now(UTC).strftime(FORMAT),
        "schema_version": 1,
        "source": "injected",
        "volt": 170.0,
        "rotate": 450.0,
        "pressure": 100.0,
        "vibration": 40.0,
    }
    e.update(changes)
    return e


def normal(machine, hour):
    """A reading with small variations, all far from every alert threshold."""
    return event(
        machine,
        hour,
        volt=170.0 + hour % 5,
        rotate=450.0 + hour % 7,
        pressure=100.0 + hour % 4,
        vibration=40.0 + hour % 3,
    )


def invalid_messages():
    """Eight messages, each breaking a different validation rule."""
    good = event(31, 1)
    no_volt = {k: v for k, v in good.items() if k != "volt"}
    return [
        b"hello this is not json",
        no_volt,
        {**good, "event_type": "error"},
        {**good, "machine_id": 101},
        {**good, "event_time": "not-a-date"},
        {**good, "volt": 600.0},
        {**good, "source": "weird"},
        {**good, "event_time": "2027-01-01T00:00:00Z"},
    ]


def build(phase):
    """Return a list of (key, value) pairs for the phase."""
    out = []
    if phase == "A":
        out += [(m, normal(m, h)) for m in range(1, 6) for h in range(24)]  # 120 readings
        out += [  # one per-reading alert rule each
            (11, event(11, 10, volt=250.0)),
            (12, event(12, 10, rotate=200.0)),
            (13, event(13, 10, pressure=160.0)),
            (14, event(14, 10, vibration=70.0)),
        ]
        out += [(21, event(21, h, volt=190.0)) for h in range(24)]  # day average 190 > 185
        out += [(22, event(22, h, volt=195.0)) for h in range(10)]  # too few readings: no alert
        out += [("bad", m) for m in invalid_messages()]
    elif phase == "DUPS":
        out += [(1, normal(1, h)) for h in range(10)]  # same machine and event_time as phase A
    elif phase == "B":
        out += [(1, normal(1, 27))]  # 2015-07-02 03:00: watermark 01:00 closes day 2015-07-01
    elif phase == "C":
        out += [(41, event(41, h)) for h in range(5)]
    else:
        sys.exit(f"unknown phase {phase!r}: use A, DUPS, B or C")
    return out


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else ""
    producer = KafkaProducer(bootstrap_servers=os.getenv("KAFKA_HOST", "localhost:29092"))
    messages = build(phase)
    for key, value in messages:
        raw = value if isinstance(value, bytes) else json.dumps(value).encode()
        producer.send("sensor.raw", key=str(key).encode(), value=raw)
    producer.flush()
    producer.close()
    print(f"phase {phase}: sent {len(messages)} messages")


if __name__ == "__main__":
    main()
