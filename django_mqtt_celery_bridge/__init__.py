"""Django side of mqtt-celery-bridge.

The Go bridge sends one Celery task per MQTT message:
``django_mqtt_celery_bridge.dispatch(topic=..., payload=...)``. The task runs
the handlers registered for the topic::

    # myapp/mqtt_handlers.py
    from django_mqtt_celery_bridge import mqtt_handler

    @mqtt_handler('devices/+device_id/#', json=True)
    def device_message(topic, payload, device_id):
        ...
"""
from .registry import Pattern, handlers_for, mqtt_handler, registry

__version__ = '0.2.1'

#: The Celery task the bridge calls (MQTTBRIDGE_TASK's default).
TASK_NAME = 'django_mqtt_celery_bridge.dispatch'

__all__ = ['TASK_NAME', 'Pattern', 'handlers_for', 'mqtt_handler', 'registry', '__version__']
