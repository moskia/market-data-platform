"""What lets the monitor stop and catch up later without losing or inventing alerts."""

from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Set, Tuple

Partition = Tuple[str, int]


class MessageClock:
    """Time measured by the messages themselves (their Kafka timestamps), not by the wall clock.

    After a restart the monitor re-reads what it missed. Judged against the wall clock, every one
    of those messages would look seconds late; judged against its own Kafka timestamp, it looks
    exactly as it did when it arrived.

    Kafka hands partitions over in batches, so while catching up one partition can be seconds
    ahead of another. Two times are therefore kept apart:
      - a message is judged at its own time (on_message);
      - checks that wait for time to pass (stale feed, missing sequence number) use the
        watermark: the time every partition has reached. A message still to come from a slower
        partition can't be older than it, so nothing is declared missing too early.

    A partition with nothing left to read follows the wall clock: a quiet partition must not stop
    time, or a feed that went silent would never be reported.
    """

    def __init__(self):
        self._unknown: Set[Partition] = set()  # given by Kafka, nothing heard from it yet
        self._at_end: Set[Partition] = set()  # nothing left to read
        self._reached: Dict[Partition, datetime] = {}

    def assigned(self, partitions: Iterable[Partition]) -> None:
        self._unknown.update(partitions)

    def revoked(self, partitions: Iterable[Partition]) -> None:
        for partition in partitions:
            self._unknown.discard(partition)
            self._at_end.discard(partition)
            self._reached.pop(partition, None)

    def on_message(self, partition: Partition, kafka_ms: int) -> datetime:
        time = datetime.fromtimestamp(kafka_ms / 1000, timezone.utc)
        self._unknown.discard(partition)
        self._at_end.discard(partition)
        if partition not in self._reached or time > self._reached[partition]:
            self._reached[partition] = time
        return time

    def on_end(self, partition: Partition) -> None:
        """Kafka says this partition has nothing more to read for now."""
        self._unknown.discard(partition)
        self._at_end.add(partition)

    def watermark(self, wall: datetime) -> Optional[datetime]:
        """None before Kafka has given any partition, or while one given hasn't been heard from:
        it may still hold older messages."""
        if self._unknown or not (self._reached or self._at_end):
            return None
        behind = [t for p, t in self._reached.items() if p not in self._at_end]
        return min(behind, default=wall)


class Offsets:
    """The next message to read, per partition, for messages whose rows are saved.

    Kafka is told a position only after SQLite has committed the rows of every message before it.
    A crash can then only make the monitor re-read messages (a few repeated alerts), never skip
    them.
    """

    def __init__(self):
        self._read: Dict[Partition, int] = {}

    def read(self, topic: str, partition: int, offset: int) -> None:
        self._read[(topic, partition)] = offset + 1

    def take(self) -> List[Tuple[str, int, int]]:
        """(topic, partition, next offset) to hand to Kafka, once the rows are committed."""
        positions = [(topic, partition, offset) for (topic, partition), offset in self._read.items()]
        self._read.clear()
        return positions
