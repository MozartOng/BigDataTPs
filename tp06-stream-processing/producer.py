"""producer.py - TP06: send synthetic campus check-in events to Kafka.

Usage:
    python producer.py                    # eventTimes anchored on "now" (as in the lab handout)
    python producer.py --scenario morning # eventTimes anchored at 08:14:30 campus time,
                                          # so some check-ins fall after 08:15 (Task 5)
    python producer.py --late-demo        # adds a far-future event, then a very late one,
                                          # to show the watermark dropping late data
"""
import argparse
import json
import time
from datetime import datetime, time as dtime, timedelta, timezone

from kafka import KafkaProducer

TOPIC = "campus-events"
BOOTSTRAP = "localhost:9092"

# Algeria (University of Eloued) is UTC+1 all year, no daylight saving time.
CAMPUS_TZ = timezone(timedelta(hours=1))

# (studentId, eventType, department, seconds after the base time)
EVENTS = [
    ("S101", "check-in", "Computer Science", 2),
    ("S204", "check-in", "Mathematics", 8),
    ("S101", "open-course", "Computer Science", 15),
    ("S305", "check-in", "Physics", 22),
    ("S411", "check-in", "Computer Science", 35),
    ("S204", "check-in", "Mathematics", 48),
    ("S512", "check-in", "Physics", 12),  # deliberately out of order (older eventTime, sent last)
]


def get_base_time(scenario: str) -> datetime:
    """Return the base time (UTC) that all event offsets are added to."""
    if scenario == "morning":
        today = datetime.now(CAMPUS_TZ).date()
        local = datetime.combine(today, dtime(8, 14, 30), tzinfo=CAMPUS_TZ)
        return local.astimezone(timezone.utc)
    return datetime.now(timezone.utc).replace(microsecond=0)


def build_event(event_id, student, event_type, dept, event_time):
    return {
        "eventId": event_id,
        "studentId": student,
        "eventType": event_type,
        "department": dept,
        "eventTime": event_time.isoformat(),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["now", "morning"], default="now")
    parser.add_argument("--delay", type=float, default=1.0, help="seconds between events")
    parser.add_argument("--late-demo", action="store_true",
                        help="send an event far in the future, then a very late one")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
    )

    base = get_base_time(args.scenario)
    to_send = list(EVENTS)
    if args.late_demo:
        # +200 s pushes the watermark past the first window; the second event
        # (eventTime = base + 5 s) then arrives too late for that window.
        to_send.append(("S620", "check-in", "Physics", 100))
        to_send.append(("S777", "check-in", "Computer Science", 5))

    try:
        for event_id, (student, event_type, dept, seconds) in enumerate(to_send, 1):
            if args.late_demo and event_id == len(to_send):
                # Wait so the previous event is processed in an earlier micro-batch
                # and the watermark has time to advance.
                time.sleep(15)
            event = build_event(event_id, student, event_type, dept,
                                base + timedelta(seconds=seconds))
            producer.send(TOPIC, value=event)
            print("Sent:", event)
            time.sleep(args.delay)
        producer.flush()
    finally:
        producer.close()


if __name__ == "__main__":
    main()
