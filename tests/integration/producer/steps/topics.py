from __future__ import annotations

from ..clients.admin import TopicAdmin
from ..data.topics import LOGICAL_TOPIC_KEYS, unique_topic_name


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

    def _create(self, name_key: str, *, partitions: int = 2) -> str:
        name = unique_topic_name(self._run_id, self._test_slug, name_key)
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

    def default_mapping(self) -> dict[str, str]:
        runs_name = self._create("runs-errors")
        domain_name = self._create("domain")
        return {
            "runs": runs_name,
            "errors": runs_name,
            "game_cards": domain_name,
            "comments": domain_name,
            "analyses": domain_name,
            "letsplays": domain_name,
        }

    def cleanup(self) -> None:
        self._admin.delete_topics(self._created)
        self._created.clear()
        self._mapping.clear()
