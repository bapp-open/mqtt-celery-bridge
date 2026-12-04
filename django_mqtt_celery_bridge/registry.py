"""Topic patterns and the handler registry.

A pattern is an MQTT topic filter whose wildcards may be named:

- ``+`` matches one level; ``+name`` also passes it as ``name=...``;
- ``#`` (last level only) matches any number of levels, including none;
  ``#name`` passes them as one string (``''`` when there are none).

``devices/+device_id/#`` matches ``devices/d1``, ``devices/d1/status`` and
``devices/d1/a/b`` with ``device_id='d1'``, as the MQTT filter
``devices/+/#`` would.
"""
import json as _json
import logging
from dataclasses import dataclass, field
from typing import Callable, Optional

logger = logging.getLogger('django_mqtt_celery_bridge')


class Pattern:
    """A compiled topic pattern."""

    def __init__(self, pattern: str):
        if not isinstance(pattern, str) or not pattern:
            raise ValueError('topic pattern must be a non-empty string')
        self.pattern = pattern
        self.levels = pattern.split('/')
        self.names = []
        for i, level in enumerate(self.levels):
            if level.startswith('#'):
                if i != len(self.levels) - 1:
                    raise ValueError(f'{pattern!r}: # must be the last level')
                self._name(level[1:], pattern)
            elif level.startswith('+'):
                self._name(level[1:], pattern)
            elif '+' in level or '#' in level:
                raise ValueError(f'{pattern!r}: wildcards must take a whole level ({level!r})')

    def _name(self, name, pattern):
        if not name:
            return
        if not name.isidentifier():
            raise ValueError(f'{pattern!r}: {name!r} is not a valid parameter name')
        if name in self.names or name in ('topic', 'payload'):
            raise ValueError(f'{pattern!r}: parameter {name!r} is used twice')
        self.names.append(name)

    @property
    def mqtt_filter(self) -> str:
        """The plain MQTT topic filter (names removed), for MQTT_TOPICS."""
        return '/'.join('#' if lv.startswith('#') else '+' if lv.startswith('+') else lv
                        for lv in self.levels)

    def match(self, topic: str) -> Optional[dict]:
        """Return the named parameters when ``topic`` matches, else None."""
        parts = topic.split('/')
        params = {}
        for i, level in enumerate(self.levels):
            if level.startswith('#'):
                # MQTT: a filter ending in /# also matches its parent level;
                # topics starting with $ never match a leading wildcard.
                if i == 0 and topic.startswith('$'):
                    return None
                if level[1:]:
                    params[level[1:]] = '/'.join(parts[i:])
                return params
            if i >= len(parts):
                return None
            if level.startswith('+'):
                if i == 0 and topic.startswith('$'):
                    return None
                if level[1:]:
                    params[level[1:]] = parts[i]
            elif level != parts[i]:
                return None
        return params if len(parts) == len(self.levels) else None

    def __repr__(self):
        return f'Pattern({self.pattern!r})'


@dataclass
class Handler:
    pattern: Pattern
    func: Callable
    json: bool = False
    name: str = field(default='')

    def __call__(self, topic: str, payload: str, params: dict):
        if self.json:
            try:
                payload = _json.loads(payload)
            except ValueError:
                logger.warning('%s: payload on %s is not JSON: %.200r', self.name, topic, payload)
                return
        return self.func(topic, payload, **params)


class Registry:
    def __init__(self):
        self.handlers: list[Handler] = []

    def add(self, pattern, func, json=False):
        h = Handler(Pattern(pattern), func, json, f'{func.__module__}.{func.__qualname__}')
        self.handlers = [x for x in self.handlers if x.name != h.name]  # re-import keeps one
        self.handlers.append(h)
        return h

    def clear(self):
        self.handlers = []

    def for_topic(self, topic: str):
        out = []
        for h in self.handlers:
            params = h.pattern.match(topic)
            if params is not None:
                out.append((h, params))
        return out


registry = Registry()


def mqtt_handler(pattern: str, *, json: bool = False):
    """Register ``func(topic, payload, **params)`` for messages on ``pattern``.

    With ``json=True`` the payload is decoded first; a payload that is not
    JSON is logged and skipped. Every matching handler runs, in registration
    order.
    """
    def decorator(func):
        registry.add(pattern, func, json=json)
        return func
    return decorator


def handlers_for(topic: str):
    """The handlers (and their parameters) that a message on topic runs."""
    return registry.for_topic(topic)
