from __future__ import annotations

from dataclasses import dataclass, field

from ..clients.consumer import ConsumedMessage
from ..clients.producer import Delivery
from ..data.envelope import EventEnvelope
from .consume import ConsumeSteps
from .offsets import OffsetSteps
from .publish import PublishSteps


@dataclass
class PipelineResult:
    deliveries: list[Delivery] = field(default_factory=list)
    messages: list[ConsumedMessage] = field(default_factory=list)
    committed: dict[int, int] = field(default_factory=dict)
    end_offsets: dict[int, int] = field(default_factory=dict)
    lag: dict[int, int] = field(default_factory=dict)


class PipelineSteps:
    def __init__(
        self,
        publish: PublishSteps,
        consume: ConsumeSteps,
        offsets: OffsetSteps,
    ) -> None:
        self.publish = publish
        self.consume = consume
        self.offsets = offsets

    def publish_read_commit(
        self,
        topic: str,
        events: list[EventEnvelope],
        group: str,
        partitions: list[int],
        *,
        expected: int | None = None,
        timeout: float = 10.0,
    ) -> PipelineResult:
        deliveries = self.publish.batch(topic, events)
        self.consume.subscribe(topic)
        messages = self.consume.read_until(
            expected if expected is not None else len(events),
            timeout=timeout,
        )
        self.consume.commit()
        return PipelineResult(
            deliveries=deliveries,
            messages=messages,
            committed=self.offsets.committed(group, topic, partitions),
            end_offsets=self.offsets.end_offsets(topic, partitions),
            lag=self.offsets.lag(group, topic, partitions),
        )
