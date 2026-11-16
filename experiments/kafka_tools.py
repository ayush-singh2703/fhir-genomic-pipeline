"""Kafka access for the runner: consumer lag, pipeline events, fault commands.

The runner measures lag itself (rather than asking the Processing Service),
so lag is still recorded while the Processing Service is crashed.
"""
import json
import threading
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka import ConsumerGroupTopicPartitions

# consumer group -> topic it consumes
CONSUMER_GROUPS = {
    "processing-orders": "order.created",
    "mock-lab": "lab.requests",
    "processing-acks": "lab.acks",
}
PIPELINE_EVENTS_TOPIC = "pipeline.events"
FAULT_CONTROL_TOPIC = "fault.control"
TIMEOUT_S = 5


class LagReader:
    def __init__(self, bootstrap):
        self.admin = AdminClient({"bootstrap.servers": bootstrap})
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": f"runner-offsets-{uuid.uuid4()}",
            "enable.auto.commit": False,
        })

    def _partitions(self, topic):
        metadata = self.consumer.list_topics(topic, timeout=TIMEOUT_S)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            return []
        return sorted(topic_metadata.partitions.keys())

    def group_lag(self, group, topic):
        partitions = [TopicPartition(topic, p) for p in self._partitions(topic)]
        if not partitions:
            return 0
        futures = self.admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, partitions)])
        committed = futures[group].result(timeout=TIMEOUT_S)
        lag = 0
        for tp in committed.topic_partitions:
            low, high = self.consumer.get_watermark_offsets(
                TopicPartition(topic, tp.partition), timeout=TIMEOUT_S, cached=False)
            # No committed offset yet: the group starts from the earliest message
            position = tp.offset if tp.offset is not None and tp.offset >= 0 else low
            lag += max(0, high - position)
        return lag

    def all_lags(self):
        """{group: lag} plus 'total'; a group that cannot be read is reported as None."""
        lags = {}
        for group, topic in CONSUMER_GROUPS.items():
            try:
                lags[group] = self.group_lag(group, topic)
            except (KafkaException, Exception):
                lags[group] = None
        lags["total"] = sum(v for v in lags.values() if v is not None)
        return lags

    def close(self):
        self.consumer.close()


class LagSampler(threading.Thread):
    """Records lag every interval_s seconds until stop() is called."""

    def __init__(self, bootstrap, interval_s=2.0):
        super().__init__(daemon=True)
        self.reader = LagReader(bootstrap)
        self.interval_s = interval_s
        self.samples = []
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            sample = {"timestamp_ms": int(time.time() * 1000)}
            sample.update(self.reader.all_lags())
            self.samples.append(sample)
            self._stop_event.wait(self.interval_s)

    def latest_total(self):
        return self.samples[-1]["total"] if self.samples else None

    def stop(self):
        self._stop_event.set()
        self.join(timeout=10)
        self.reader.close()


class PipelineEventCollector(threading.Thread):
    """Collects retry/DLQ events published after the run started."""

    def __init__(self, bootstrap):
        super().__init__(daemon=True)
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": f"runner-events-{uuid.uuid4()}",
            "enable.auto.commit": False,
        })
        self.events = []
        self._stop_event = threading.Event()
        # Start at the current end of the topic: only this run's events
        metadata = self.consumer.list_topics(PIPELINE_EVENTS_TOPIC, timeout=TIMEOUT_S)
        topic_metadata = metadata.topics.get(PIPELINE_EVENTS_TOPIC)
        partitions = sorted(topic_metadata.partitions.keys()) if topic_metadata and not topic_metadata.error else [0]
        assignments = []
        for p in partitions:
            _, high = self.consumer.get_watermark_offsets(
                TopicPartition(PIPELINE_EVENTS_TOPIC, p), timeout=TIMEOUT_S, cached=False)
            assignments.append(TopicPartition(PIPELINE_EVENTS_TOPIC, p, high))
        self.consumer.assign(assignments)

    def run(self):
        while not self._stop_event.is_set():
            message = self.consumer.poll(0.5)
            if message is None or message.error():
                continue
            try:
                self.events.append(json.loads(message.value()))
            except (ValueError, TypeError):
                continue

    def stop(self):
        # Give in-flight events a moment to arrive
        time.sleep(3)
        self._stop_event.set()
        self.join(timeout=10)
        self.consumer.close()


def send_fault_command(bootstrap, target, action):
    """Asks one instance of `target` to crash. Returns the issue time in ms."""
    producer = Producer({"bootstrap.servers": bootstrap})
    issued_at_ms = int(time.time() * 1000)
    payload = json.dumps({"target": target, "action": action, "issuedAtMs": issued_at_ms})
    producer.produce(FAULT_CONTROL_TOPIC, key=target, value=payload)
    producer.flush(10)
    return issued_at_ms
