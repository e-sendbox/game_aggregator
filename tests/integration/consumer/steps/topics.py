from __future__ import annotations

from ..clients.admin import TopicAdmin
from ..data.topics import LOGICAL_TOPIC_KEYS, unique_group_name, unique_topic_name


class TopicSteps:
    def __init__(
        self,
        admin: TopicAdmin,
        run_id: str,
        test_slug: str,
    ) -> None:
        self._admin = admin
        self._run_id = run_id
        self._test_slug = test_slug
        self._mapping: dict[str, str] = {}
        self._created: list[str] = []
        self.group_id = unique_group_name(run_id, test_slug)
        self.topic_prefix = f"test.{run_id}.{test_slug}."

    def _create(self, key: str, *, partitions: int = 2) -> str:
        name = unique_topic_name(self._run_id, self._test_slug, key)
        self._admin.create_topic(
            name,
            partitions=partitions,
            replication_factor=1,
        )
        self._created.append(name)
        return name

    def for_key(self, key: str = "runs") -> str:
        if key not in self._mapping:
            self._mapping[key] = self._create(key)
        return self._mapping[key]

    def all(self) -> dict[str, str]:
        return {key: self.for_key(key) for key in LOGICAL_TOPIC_KEYS}

    def topic_name(self, key: str = "runs") -> str:
        return self.for_key(key)

    def cleanup(self) -> None:
        self._admin.delete_group(self.group_id)
        self._admin.delete_topics(self._created)
        self._created.clear()
        self._mapping.clear()
