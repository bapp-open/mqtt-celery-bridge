from django.apps import AppConfig


class MqttCeleryBridgeConfig(AppConfig):
    name = 'django_mqtt_celery_bridge'
    verbose_name = 'MQTT Celery bridge'

    def ready(self):
        # Import <app>/mqtt_handlers.py of every installed app, the way Django
        # imports admin.py, so that the handlers are registered in the worker.
        from django.conf import settings
        from django.utils.module_loading import autodiscover_modules

        from . import tasks  # noqa: F401 - registers the dispatch task

        modules = getattr(settings, 'MQTT_BRIDGE_HANDLER_MODULES', ['mqtt_handlers'])
        autodiscover_modules(*modules)
