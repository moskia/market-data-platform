"""Reads both topics, runs the checks, and saves what the dashboard needs.

    python -m monitor.main [--bootstrap localhost:9092] [--db monitor.db]
"""

import argparse
import os
import signal
from time import monotonic
from datetime import datetime, timedelta, timezone
from typing import List

from confluent_kafka import (
    TIMESTAMP_NOT_AVAILABLE,
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)

from monitor.checks import LATENCY_OUTLIER, Alert, Check, all_checks
from monitor.models import ConsolidatedQuote, RawQuote
from monitor.progress import MessageClock, Offsets
from monitor.store import KEEP_FOR, Store

RAW_TOPIC = "raw-feed-events"
CONSOLIDATED_TOPIC = "consolidated-book"
TICK = timedelta(milliseconds=100)
STATS_EVERY = timedelta(seconds=1)


class Monitor:
    """Everything except Kafka: turns messages and time into alerts and stats in the store."""

    def __init__(self, store: Store, checks: List[Check]):
        self.store = store
        self.checks = checks
        self.raw_count = 0
        self.consolidated_count = 0
        self.invalid_count = 0

    def on_raw(self, text: str, now: datetime) -> List[Alert]:
        try:
            quote = RawQuote.from_json(text)
        except (ValueError, KeyError, TypeError):
            self.invalid_count += 1
            return []

        self.raw_count += 1
        return self._save([a for check in self.checks for a in check.on_raw(quote, now)])

    def on_consolidated(self, text: str, now: datetime) -> List[Alert]:
        try:
            quote = ConsolidatedQuote.from_json(text)
        except (ValueError, KeyError, TypeError):
            self.invalid_count += 1
            return []

        self.consolidated_count += 1
        self.store.save_book(quote)
        return self._save([a for check in self.checks for a in check.on_consolidated(quote, now)])

    def on_tick(self, now: datetime) -> List[Alert]:
        return self._save([a for check in self.checks for a in check.on_tick(now)])

    def save_stats(self, now: datetime) -> None:
        """Message counts since the last call, then start counting again."""
        self.store.add_stats(now, self.raw_count, self.consolidated_count, self.invalid_count)
        self.raw_count = self.consolidated_count = self.invalid_count = 0
        self.store.forget_before(now - KEEP_FOR)

    def _save(self, alerts: List[Alert]) -> List[Alert]:
        self.store.add_alerts(alerts)
        return alerts


def main() -> None:
    parser = argparse.ArgumentParser(description="Watches the market data feed for problems.")
    parser.add_argument(
        "--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    parser.add_argument("--db", default=os.environ.get("MONITOR_DB", "monitor.db"))
    parser.add_argument("--group", default="market-data-monitor")
    args = parser.parse_args()

    store = Store(args.db)
    monitor = Monitor(store, all_checks())
    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": args.group,
            "auto.offset.reset": "latest",
            # A message's position is saved only once its rows are in SQLite (see Offsets), and
            # auto-commit then sends the saved positions to Kafka every few seconds.
            "enable.auto.offset.store": False,
            # Tells the clock when a partition has nothing left to read (see MessageClock).
            "enable.partition.eof": True,
            # Without Kafka, librdkafka would otherwise log a failed connection every few ms.
            "log_level": 2,
        }
    )

    try:
        consumer.list_topics(timeout=5)
    except KafkaException:
        consumer.close()
        raise SystemExit(f"Kafka is not reachable at {args.bootstrap}. Is it running?")

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    print(f"Watching {RAW_TOPIC} and {CONSOLIDATED_TOPIC}; writing to {args.db}")
    clock = MessageClock()
    offsets = Offsets()

    def names(partitions):
        return [(p.topic, p.partition) for p in partitions]

    consumer.subscribe(
        [RAW_TOPIC, CONSOLIDATED_TOPIC],
        on_assign=lambda _, partitions: clock.assigned(names(partitions)),
        on_revoke=lambda _, partitions: clock.revoked(names(partitions)),
    )
    next_tick = next_stats = None
    catching_up, read, started, started_at = True, 0, monotonic(), datetime.now(timezone.utc)
    latency_outliers = 0

    def save() -> None:
        """Commit the rows, then tell Kafka the monitor is done with those messages."""
        store.commit()
        positions = [TopicPartition(t, p, o) for t, p, o in offsets.take()]
        if positions:
            try:
                consumer.store_offsets(offsets=positions)
            except KafkaException:
                pass  # a partition was taken away; its new reader re-reads from the last save

    try:
        while running:
            message = consumer.poll(TICK.total_seconds())
            alerts: List[Alert] = []

            if message is None:
                pass
            elif message.error() is None:
                read += 1
                kind, kafka_ms = message.timestamp()
                if kind == TIMESTAMP_NOT_AVAILABLE:
                    kafka_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                at = clock.on_message((message.topic(), message.partition()), kafka_ms)

                text = message.value().decode("utf-8")
                if message.topic() == RAW_TOPIC:
                    alerts += monitor.on_raw(text, at)
                else:
                    alerts += monitor.on_consolidated(text, at)
                offsets.read(message.topic(), message.partition(), message.offset())
            elif message.error().code() == KafkaError._PARTITION_EOF:
                clock.on_end((message.topic(), message.partition()))
            else:
                continue

            now = clock.watermark(datetime.now(timezone.utc))
            if now is None:
                continue

            if catching_up and now >= started_at:
                catching_up = False
                print(f"Caught up: {read} messages read in {monotonic() - started:.1f} s")

            if next_tick is None:
                next_tick, next_stats = now + TICK, now + STATS_EVERY

            if now >= next_tick:
                alerts += monitor.on_tick(now)
                save()
                next_tick = now + TICK

            if now >= next_stats:
                monitor.save_stats(now)
                next_stats = now + STATS_EVERY

            for alert in alerts:
                if alert.check == LATENCY_OUTLIER:
                    latency_outliers += 1  # too many to print: see the dashboard
                else:
                    print(f"{alert.time:%H:%M:%S.%f}"[:-3], alert.check, alert.subject, alert.message)
    finally:
        save()  # rows first, then positions: close() sends the positions to Kafka
        consumer.close()
        store.close()
        print(f"Stopped. Latency outliers seen: {latency_outliers}")

if __name__ == "__main__":
    main()
