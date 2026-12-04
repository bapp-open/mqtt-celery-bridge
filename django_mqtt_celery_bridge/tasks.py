"""The task mqtt-celery-bridge calls for every MQTT message."""
import logging

from celery import shared_task

from . import TASK_NAME
from .registry import handlers_for

logger = logging.getLogger('django_mqtt_celery_bridge')


@shared_task(name=TASK_NAME, ignore_result=True)
def dispatch(topic: str, payload: str):
    """Run every handler registered for ``topic``.

    All matching handlers run even if one fails; the first failure is then
    raised, so that the task is marked failed (and reported).
    """
    matched = handlers_for(topic)
    if not matched:
        logger.warning('no mqtt_handler for topic %s', topic)
        return
    first_error = None
    for handler, params in matched:
        try:
            handler(topic, payload, params)
        except Exception as exc:  # noqa: BLE001 - re-raised below
            logger.exception('%s failed on topic %s', handler.name, topic)
            if first_error is None:
                first_error = exc
    if first_error is not None:
        raise first_error
