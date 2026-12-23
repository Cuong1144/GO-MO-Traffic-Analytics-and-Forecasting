"""Shared GO-MO topic, routing and offset conventions for M13–M16."""
import os
import signal
from typing import NamedTuple

from confluent_kafka import Consumer, Producer

BOOTSTRAP = "127.0.0.1:9092"
PARTITIONS = 3
RAW = "gomo.traffic.raw"
CLEAN = "gomo.traffic.clean"
QUARTER = "gomo.traffic.15m"
FORECAST = "gomo.forecast"
DLQ = "gomo.dlq"


class Retention(NamedTuple):
    hours: int
    mib_per_partition: int

    def config(self):
        return {
            "cleanup.policy": "delete",
            "message.timestamp.type": "LogAppendTime",
            "retention.ms": str(self.hours * 3600000),
            "retention.bytes": str(self.mib_per_partition * 1024**2),
            "segment.bytes": str(32 * 1024**2),
            "segment.ms": "3600000",
            "min.insync.replicas": "1",
        }


TOPICS = {
    RAW: Retention(24, 1536),
    CLEAN: Retention(24, 1536),
    QUARTER: Retention(72, 512),
    FORECAST: Retention(24, 768),
    DLQ: Retention(72, 128),
}


class Route(NamedTuple):
    module: str
    group_id: str
    topic: str


GROUPS = {
    "G01": Route("M16", "gomo-raw-archive", RAW),
    "G02": Route("M14", "gomo-cleaning", RAW),
    "G03": Route("M14", "gomo-statistics", CLEAN),
    "G04": Route("M14", "gomo-aggregation", CLEAN),
    "G05": Route("M15", "gomo-inference", QUARTER),
    "G06": Route("M16", "gomo-forecast-serving", FORECAST),
    "G07": Route("M16", "gomo-forecast-archive", FORECAST),
}


def producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "partitioner": "murmur2_random",
        "message.timeout.ms": 30000,
    })


def stop_requested():
    """On SIGTERM finish the current batch before closing the Kafka client."""
    requested = False

    def stop(*_):
        nonlocal requested
        requested = True

    signal.signal(signal.SIGTERM, stop)
    return lambda: requested


def consumer(group, *, prefix="", on_assign=None, on_revoke=None, on_lost=None, max_poll_ms=300000):
    """One worker per group initially. Persist output/state before an explicit commit."""
    route = GROUPS[group]
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": prefix + route.group_id,
        "client.id": f"gomo-{group}-{os.getpid()}",
        "max.poll.interval.ms": max_poll_ms,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": False,
        "isolation.level": "read_committed",
        "group.protocol": "classic",
        "partition.assignment.strategy": "range",
    })
    callbacks = {"on_assign": on_assign, "on_revoke": on_revoke, "on_lost": on_lost}
    client.subscribe([prefix + route.topic], **{k: v for k, v in callbacks.items() if v})
    return client
