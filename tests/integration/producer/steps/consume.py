from __future__ import annotations

from ..clients.consumer import ProbeConsumer, ProbeMessage


class ProbeSteps:
    def __init__(self, consumer: ProbeConsumer) -> None:
        self._consumer = consumer

    def from_beginning(
        self,
        topic: str,
        *,
        expected: int | None = None,
        timeout: float = 5.0,
    ) -> list[ProbeMessage]:
        return self._consumer.read_topic(
            topic,
            expected=expected,
            timeout=timeout,
        )

    def close(self) -> None:
        self._consumer.close()
