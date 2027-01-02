from __future__ import annotations

EVENT_GROUPS: dict[str, tuple[str, ...]] = {
    "runs": (
        "run.started",
        "run.finished",
        "run.failed",
        "run.requested",
        "run.reset",
        "run.skipped",
        "run.scheduled",
        "stage.started",
        "stage.finished",
        "stage.progress",
    ),
    "game_cards": (
        "game.discovered",
        "game.added",
        "game.updated",
        "game.failed",
    ),
    "comments": (
        "comments.collection_started",
        "comments.collected",
        "comments.collection_failed",
        "comments.collection_finished",
    ),
    "analyses": (
        "analysis.started",
        "analysis.finished",
        "analysis.run_finished",
    ),
    "letsplays": (
        "letsplay.search_finished",
        "letsplay.summary_finished",
    ),
    "errors": (
        "error",
        "consumer.error",
        "platform.not_found",
    ),
}

EVENT_TOPIC_KEY: dict[str, str] = {
    event_type: topic_key
    for topic_key, event_types in EVENT_GROUPS.items()
    for event_type in event_types
}

ALL_EVENT_TYPES = tuple(EVENT_TOPIC_KEY)
