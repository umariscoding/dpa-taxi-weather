"""
Replays the recorded taxi events into a Kafka topic.

Every event keeps its original event time (the pickup time). We only choose
WHEN we send it: the replay clock runs SPEED times faster than a real clock.
SPEED=60 means one hour of taxi data per minute.

To test the stream we also break things on purpose (all settings by env variable):
  LATE_PROB / MAX_LATENESS  some events are sent late, up to MAX_LATENESS seconds of event time
  DUP_PROB                  some events are sent twice (like an api that repeats a record)
  BAD_PROB                  some messages are broken (not json, field missing, wrong type)
(send_at in the sample file: when to send an event with a wrong event time, see make_sample.py)

Each message gets one extra field, replay_clock: the time on the replay clock
when we sent it. replay_clock minus event_time is the delay we measure in the notebook.
"""

import heapq
import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.getenv("TOPIC", "taxi-trips")
SAMPLE = os.getenv("SAMPLE", "/sample/trips_sample.jsonl")
SPEED = float(os.getenv("SPEED", "60"))
LATE_PROB = float(os.getenv("LATE_PROB", "0"))
MAX_LATENESS = float(os.getenv("MAX_LATENESS", "600"))
DUP_PROB = float(os.getenv("DUP_PROB", "0"))
BAD_PROB = float(os.getenv("BAD_PROB", "0"))
SEED = int(os.getenv("SEED", "42"))  # same seed = same broken messages every run

TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"


def to_seconds(text):
    """'2026-02-23T07:00:00' -> seconds since 1970 (we treat all times as UTC)"""
    return datetime.strptime(text, TIME_FORMAT).replace(tzinfo=timezone.utc).timestamp()


def to_text(seconds):
    return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime(TIME_FORMAT)


def make_topic_empty():
    """Delete the topic and create it again, so every run starts with an empty topic."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if TOPIC in admin.list_topics(timeout=10).topics:
        for future in admin.delete_topics([TOPIC]).values():
            future.result()
        while TOPIC in admin.list_topics(timeout=10).topics:
            time.sleep(0.5)
    while True:
        try:
            for future in admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)]).values():
                future.result()
            break
        except Exception:  # kafka needs a moment to finish the delete
            time.sleep(1)


def break_message(event):
    """Return a broken version of the message (text, not json)."""
    kind = random.choice(["not_json", "missing_time", "missing_id", "wrong_type"])
    if kind == "not_json":
        return "{this is not json"
    broken = dict(event)
    if kind == "missing_time":
        del broken["event_time"]
    elif kind == "missing_id":
        del broken["trip_id"]
    else:
        broken["fare"] = "twelve dollars"
    return json.dumps(broken)


def main():
    random.seed(SEED)
    with open(SAMPLE) as f:
        events = [json.loads(line) for line in f]
    # the file is already in sending order (strange old timestamps are in between)
    print(f"{len(events)} events, speed {SPEED:g}x, late {LATE_PROB}, dup {DUP_PROB}, bad {BAD_PROB}")

    make_topic_empty()
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 20})

    start_event = to_seconds(events[0]["event_time"])
    start_real = time.time()
    sent = {"on time": 0, "late": 0, "duplicates": 0, "broken": 0}
    late_events = []  # heap of (time when we send it, counter, event)

    def clock():
        """What time is it on the replay clock?"""
        return start_event + (time.time() - start_real) * SPEED

    def send(event, kind):
        event = dict(event, replay_clock=to_text(clock()))
        text = json.dumps(event)
        if random.random() < BAD_PROB:
            text = break_message(event)
            sent["broken"] += 1
        # the key is the trip id, so a repeated trip goes to the same partition
        producer.produce(TOPIC, key=event["trip_id"], value=text)
        producer.poll(0)
        sent[kind] += 1
        if random.random() < DUP_PROB:
            producer.produce(TOPIC, key=event["trip_id"], value=text)
            sent["duplicates"] += 1

    def wait_until(replay_time):
        pause = (replay_time - clock()) / SPEED
        if pause > 0.005:  # a tiny sleep is not exact, we are back on schedule at the next event
            time.sleep(pause)

    def send_late_events_until(replay_time):
        while late_events and late_events[0][0] <= replay_time:
            due, _, event = heapq.heappop(late_events)
            wait_until(due)
            send(event, "late")

    for i, event in enumerate(events):
        # a strange event has a send_at: it is sent at that time, but keeps its wrong event_time
        event_time = to_seconds(event.pop("send_at", event["event_time"]))
        send_late_events_until(event_time)
        if random.random() < LATE_PROB:
            # keep it back, it is sent later but its event time stays the same
            heapq.heappush(late_events, (event_time + random.uniform(1, MAX_LATENESS), i, event))
            continue
        wait_until(event_time)
        send(event, "on time")
        if i % 2000 == 0:
            print(f"replay clock {to_text(clock())}  sent {sum(sent.values())}")

    send_late_events_until(float("inf"))
    producer.flush()
    print("done:", sent)


main()
