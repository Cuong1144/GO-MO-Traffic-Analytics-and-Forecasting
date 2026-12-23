"""Provision missing topics, refuse incompatible layouts and inspect live offsets."""
import argparse
from pathlib import Path
import time

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, OffsetSpec, ResourceType

from .clients import BOOTSTRAP, GROUPS, PARTITIONS, TOPICS


def connect():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 2})
    meta = Path("/var/lib/gomo/kafka/meta.properties").read_text().splitlines()
    expected = next(line.split("=", 1)[1] for line in meta if line.startswith("cluster.id="))
    deadline = time.monotonic() + 90
    while True:
        try:
            info = admin.list_topics(timeout=3)
        except KafkaException:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)
            continue
        if info.cluster_id != expected or set(info.brokers) != {1}:
            raise RuntimeError(f"Unexpected Kafka cluster {info.cluster_id}: {info.brokers}")
        print(f"Cluster {info.cluster_id} broker 1 at {BOOTSTRAP}")
        return admin


def create_topics(admin, names):
    if not names:
        return
    requests = [NewTopic(name, PARTITIONS, 1, config=policy.config())
                for name, policy in names.items()]
    for future in admin.create_topics(requests, request_timeout=30).values():
        future.result()


def check_topics(admin, names):
    deadline = time.monotonic() + 30
    while True:
        topics = admin.list_topics(timeout=5).topics
        if all(name in topics and topics[name].partitions and
               all(p.leader == 1 and p.isrs == [1] for p in topics[name].partitions.values())
               for name in names):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError("Missing topic or unavailable leader/ISR: " + str(list(names)))
        time.sleep(0.5)
    resources = [ConfigResource(ResourceType.TOPIC, name) for name in names]
    for resource, future in admin.describe_configs(resources, request_timeout=15).items():
        name = resource.name
        partitions = topics[name].partitions
        if set(partitions) != set(range(PARTITIONS)) or any(
                p.replicas != [1] or p.error for p in partitions.values()):
            raise RuntimeError(f"{name}: unexpected partitions or replicas: {partitions}")
        actual = future.result()
        for key, value in names[name].config().items():
            if actual[key].value != value:
                raise RuntimeError(f"{name}: expected {key}={value}, found {actual[key].value}")
        hours, mib = names[name]
        print(f"{name}: {len(partitions)} partitions RF=1 ISR=1 {hours}h {mib} MiB/partition")


def offsets(admin, route, *, initialize=False):
    deadline = time.monotonic() + 45
    while True:
        try:
            return _offset_request(admin, route, initialize)
        except KafkaException as exc:
            if time.monotonic() >= deadline or exc.args[0].code() not in {
                KafkaError.COORDINATOR_LOAD_IN_PROGRESS, KafkaError.COORDINATOR_NOT_AVAILABLE,
                KafkaError.NOT_COORDINATOR,
            }:
                raise
            time.sleep(1)


def _offset_request(admin, route, initialize):
    parts = [TopicPartition(route.topic, p) for p in range(PARTITIONS)]
    if initialize:
        for part in parts:
            part.offset = 0
    request = ConsumerGroupTopicPartitions(route.group_id, parts)
    call = admin.alter_consumer_group_offsets if initialize else admin.list_consumer_group_offsets
    response = call([request], request_timeout=30)[route.group_id].result()
    result = {}
    for part in response.topic_partitions:
        if part.error:
            raise KafkaException(part.error)
        result[part.partition] = part.offset if part.offset >= 0 else None
    if set(result) != set(range(PARTITIONS)):
        raise RuntimeError(f"Incomplete offset response for {route.group_id}: {result}")
    return result


def end_offsets(admin, topics):
    requests = {TopicPartition(name, p): OffsetSpec.latest()
                for name in topics for p in range(PARTITIONS)}
    return {(tp.topic, tp.partition): future.result().offset
            for tp, future in admin.list_offsets(requests, request_timeout=15).items()}


def group_states(admin):
    groups = admin.list_consumer_groups(request_timeout=30).result()
    if groups.errors:
        raise RuntimeError(groups.errors)
    return {g.group_id: g.state.name for g in groups.valid}


def provision(admin):
    existing = admin.list_topics(timeout=10).topics
    missing = {name: policy for name, policy in TOPICS.items() if name not in existing}
    if missing and existing.keys() & TOPICS.keys():
        check_topics(admin, {name: TOPICS[name] for name in TOPICS if name in existing})
    create_topics(admin, missing)
    check_topics(admin, TOPICS)
    # A previous setup may have stopped after creating the topics.
    # Seed only absent groups on topics that have never received data.
    ends = end_offsets(admin, TOPICS)
    known = group_states(admin)
    for route in GROUPS.values():
        if route.group_id in known or any(ends[route.topic, p] != 0 for p in range(PARTITIONS)):
            continue
        if all(value is None for value in offsets(admin, route).values()):
            offsets(admin, route, initialize=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["provision", "status", "smoke"])
    action = parser.parse_args().action
    admin = connect()
    if action == "provision":
        provision(admin)
    else:
        check_topics(admin, TOPICS)
    states = group_states(admin)
    for code, route in GROUPS.items():
        print(code, route.module, route.group_id, states.get(route.group_id, "ABSENT"),
              route.topic, offsets(admin, route))
    if action == "smoke":
        from .smoke import run
        run(admin)
