"""Grouping and partitioning keys shared by the API, the replay producer and the stream job (D-05, D-06, D-16).

* ``user_key``: the user id, or ``anon:<user_session>`` for anonymous events (D-06). It is the Kafka message key
  everywhere, so all events of one user (or one anonymous session) stay in one partition, in order.
* ``category_key``: ``category_code`` or ``cid:<category_id>`` (D-05).
* ``session_key``: ``user_session`` or ``UNKNOWN_SESSION`` (Cassandra partition keys cannot be empty).

The stream job builds the same values with Spark column expressions (``streaming/stream_events.py``); a unit test
checks both implementations agree.
"""

from __future__ import annotations

from typing import Any, Mapping

UNKNOWN_SESSION = "unknown-session"


def user_key_of(user_id: Any, user_session: Any) -> str | None:
    """D-06: ``coalesce(user_id, 'anon:' || user_session)``; empty strings count as missing; ``None`` if neither exists."""
    if user_id is not None and str(user_id) != "":
        return str(user_id)
    if user_session is not None and str(user_session) != "":
        return f"anon:{user_session}"
    return None


def category_key_of(category_code: Any, category_id: Any) -> str | None:
    """D-05: ``coalesce(category_code, 'cid:' || category_id)``; ``None`` if neither exists."""
    if category_code is not None and str(category_code) != "":
        return str(category_code)
    if category_id is not None and str(category_id) != "":
        return f"cid:{category_id}"
    return None


def session_key_of(user_session: Any) -> str:
    return str(user_session) if user_session is not None and str(user_session) != "" else UNKNOWN_SESSION


def kafka_key_of(event: Mapping[str, Any]) -> str | None:
    """The Kafka message key of an event payload (the API and the replay producer must agree, P4-C2)."""
    return user_key_of(event.get("user_id"), event.get("user_session"))
