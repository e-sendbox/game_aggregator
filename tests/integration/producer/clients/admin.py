from __future__ import annotations

from confluent_kafka.admin import AdminClient, NewTopic

from src.clients.kafka import KafkaConfig


class TopicAdmin:
    def __init__(self, config: KafkaConfig) -> None:
        client_config = config.client_config(
            client_id=f"{config.client_id}-admin"
        )
        client_config["log_level"] = 0
        self._admin = AdminClient(client_config)

    def check_connection(self, timeout: float = 5.0) -> set[str]:
        metadata = self._admin.list_topics(timeout=timeout)
        return set(metadata.topics)

    def create_topic(
        self,
        name: str,
        *,
        partitions: int = 2,
        replication_factor: int = 1,
    ) -> None:
        futures = self._admin.create_topics(
            [
                NewTopic(
                    name,
                    num_partitions=partitions,
                    replication_factor=replication_factor,
                )
            ]
        )
        futures[name].result(timeout=10)

    def delete_topics(self, names: list[str]) -> None:
        if not names:
            return
        try:
            futures = self._admin.delete_topics(list(names))
        except Exception:
            return
        for future in futures.values():
            try:
                future.result(timeout=10)
            except Exception:
                pass

    def delete_group(self, group_id: str) -> None:
        try:
            future = self._admin.delete_consumer_groups([group_id])[group_id]
            future.result(timeout=10)
        except Exception:
            pass
