from __future__ import annotations

from src.clients.kafka import KafkaClient, load_kafka_config
from src.clients.llm_client import create_embedding_client, create_llm_client
from src.clients.metacritic import MetacriticClient
from src.db import Database
from src.services.events_service import EventsService
from src.services.publisher_service import PublisherService
from src.utils.logger import RunLogger


class WebContext:
    """Лёгкие зависимости веб-процесса: БД, логи/телеметрия, URL Metacritic, LLM-клиенты."""

    def __init__(self, config: dict) -> None:
        self.config = config
        self.db = Database(config["db"]["url"])
        self.kafka_config = load_kafka_config(config)
        self.kafka_client = KafkaClient(self.kafka_config)
        self.events = EventsService(self.kafka_config.topics)
        logging = config["logging"]
        self.rl = RunLogger(
            logging["dir"],
            logging["access_file"],
            logging["error_file"],
        )
        self.publisher = PublisherService(
            self.kafka_config,
            self.kafka_client,
            self.events,
            error_callback=self.rl.write_error_file,
        )
        self.rl.attach_publisher(self.publisher)
        if self.kafka_config.enabled:
            self.kafka_client.check(timeout=self.kafka_config.startup_timeout)
        self.mc = MetacriticClient(config, self.rl)
        self.llm = create_llm_client(config, self.rl)
        self.embedding = create_embedding_client(config, self.rl)

    def close(self) -> None:
        self.rl.close()
