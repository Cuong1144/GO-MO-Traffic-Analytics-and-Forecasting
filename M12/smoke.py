"""Broker integration test. Only the unique test namespace gets writes or deletes."""
import time
from uuid import uuid4

from confluent_kafka import KafkaException

from .admin import check_topics, create_topics, group_states, offsets
from .clients import DLQ, GROUPS, PARTITIONS, TOPICS, Route, consumer, producer


def publish(writer, topics, batch):
    delivered = set()

    def ack(error, message):
        if error:
            raise KafkaException(error)
        delivered.add((message.topic(), message.partition(), message.offset()))

    expected = set()
    for topic in topics:
        for p in range(PARTITIONS):
            expected.add((topic, p, batch))
            writer.produce(topic, key=str(p), value=f"{topic}/{p}/{batch}",
                           partition=p, on_delivery=ack)
    if writer.flush(30) or delivered != expected:
        raise RuntimeError(f"Unexpected deliveries: {delivered ^ expected}")


def receive(client, route, batch, commit=True):
    pending = set(range(PARTITIONS))
    deadline = time.monotonic() + 30
    while pending:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{route.group_id}: missing partitions {pending}")
        msg = client.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        p = msg.partition()
        if (msg.topic() != route.topic or p not in pending or msg.offset() != batch or
                msg.key() != str(p).encode() or msg.value() != f"{route.topic}/{p}/{batch}".encode()):
            raise RuntimeError(f"{route.group_id}: unexpected record {msg.value()} at {msg.offset()}")
        pending.remove(p)
        if commit:
            for part in client.commit(message=msg, asynchronous=False):
                if part.error:
                    raise KafkaException(part.error)


def expect_offsets(admin, routes, expected):
    for code, route in routes.items():
        actual = offsets(admin, route)
        if actual != dict.fromkeys(range(PARTITIONS), expected[code]):
            raise RuntimeError(f"{code}: expected {expected[code]}, got {actual}")
    print("Verified offsets on all partitions:", expected)


def check_rebalance(first, prefix):
    second = consumer("G02", prefix=prefix)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            for worker in (first, second):
                msg = worker.poll(0.2)
                if msg is not None:
                    raise RuntimeError(f"G02 unexpected replay during rebalance: {msg.error() or msg.value()}")
            left, right = ({tp.partition for tp in c.assignment()} for c in (first, second))
            if left and right and not left & right and left | right == set(range(PARTITIONS)):
                print("G02 partition assignments:", sorted(left), sorted(right))
                return
        raise TimeoutError("G02 did not split partitions across two workers")
    finally:
        second.close()


def cleanup(admin, topics, routes):
    try:
        known = group_states(admin)
        ids = [r.group_id for r in routes.values() if r.group_id in known]
        if ids:
            for future in admin.delete_consumer_groups(ids, request_timeout=30).values():
                future.result()
    finally:
        names = list(topics.keys() & admin.list_topics(timeout=10).topics.keys())
        if names:
            for future in admin.delete_topics(names, request_timeout=30).values():
                future.result()


def run(admin):
    prefix = f"m12-{uuid4().hex}-"
    topics = {prefix + name: policy for name, policy in TOPICS.items() if name != DLQ}
    routes = {code: Route(r.module, prefix + r.group_id, prefix + r.topic)
              for code, r in GROUPS.items()}
    print("Test namespace:", prefix)
    clients = {}
    try:
        create_topics(admin, topics)
        check_topics(admin, topics)
        writer = producer()
        for code in routes:
            clients[code] = consumer(code, prefix=prefix)
        publish(writer, topics, 0)
        for code, client in clients.items():
            receive(client, routes[code], 0)
        expect_offsets(admin, routes, dict.fromkeys(routes, 1))

        for code in ("G01", "G07"):
            clients.pop(code).close()
        publish(writer, topics, 1)
        for code, client in clients.items():
            receive(client, routes[code], 1, commit=code != "G05")
        clients.pop("G05").close()
        paused = ("G01", "G05", "G07")
        expect_offsets(admin, routes, {code: 1 if code in paused else 2 for code in routes})
        for code in paused:
            clients[code] = consumer(code, prefix=prefix)
            receive(clients[code], routes[code], 1)
        expect_offsets(admin, routes, dict.fromkeys(routes, 2))
        check_rebalance(clients["G02"], prefix)
    finally:
        for client in clients.values():
            client.close()
        cleanup(admin, topics, routes)
    print("PASS: independent groups, archive catch-up, uncommitted replay and cleanup")
