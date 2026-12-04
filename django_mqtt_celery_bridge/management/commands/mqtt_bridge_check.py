from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from ... import TASK_NAME
from ...registry import handlers_for, registry


class Command(BaseCommand):
    help = ('Check what mqtt-celery-bridge needs from this project: registered '
            'mqtt_handlers, and the task in the django_gobeat settings row the '
            'bridge reads (it refuses to start without it).')

    def add_arguments(self, parser):
        parser.add_argument('--task', default=getattr(settings, 'MQTT_BRIDGE_TASK', TASK_NAME),
                            help='Celery task the bridge calls (MQTTBRIDGE_TASK); default %(default)s.')
        parser.add_argument('--settings-key', default='default',
                            help='Key of the django_gobeat settings row (MQTTBRIDGE_SETTINGS_KEY).')
        parser.add_argument('--topic', action='append', default=[],
                            help='Show the handlers a message on this topic runs (repeatable).')

    def handle(self, *args, **opts):
        errors = []
        task = opts['task']

        handlers = registry.handlers
        if task == TASK_NAME:
            if not handlers:
                errors.append('no mqtt_handler is registered (define them in <app>/mqtt_handlers.py)')
            else:
                self.stdout.write(f'{len(handlers)} handler(s):')
                for h in handlers:
                    self.stdout.write(f'  {h.pattern.pattern:40} {h.name}' + ('  (json)' if h.json else ''))
                filters = sorted({h.pattern.mqtt_filter for h in handlers})
                self.stdout.write(f'MQTT_TOPICS={",".join(filters)}')

        for topic in opts['topic']:
            matched = handlers_for(topic)
            if not matched:
                self.stdout.write(f'{topic}: no handler')
            for h, params in matched:
                self.stdout.write(f'{topic}: {h.name}({", ".join(f"{k}={v!r}" for k, v in params.items())})')

        try:
            from django_gobeat.models import GobeatSettings
        except ImportError:
            errors.append('django_gobeat is not installed: the bridge reads its settings row '
                          '(add "django_gobeat" to INSTALLED_APPS)')
        else:
            row = GobeatSettings.objects.filter(key=opts['settings_key']).first()
            if row is None:
                errors.append(f'no django_gobeat settings row {opts["settings_key"]!r}: run `manage.py gobeat_sync`')
            else:
                info = (row.data.get('tasks') or {}).get(task)
                if not info or not info.get('registered'):
                    errors.append(f'task {task!r} is not registered in the settings row (version '
                                  f'{row.version[:12]}): deploy the code, then run `manage.py gobeat_sync`')
                elif info.get('unsupported'):
                    errors.append(f'task {task!r} cannot be sent by the bridge: {info["unsupported"]}')
                else:
                    resolved = info.get('resolved') or {}
                    self.stdout.write(
                        f'settings row {row.version[:12]}: {task} -> exchange {resolved.get("exchange")!r} '
                        f'routing key {resolved.get("routing_key")!r}')

        if errors:
            for e in errors:
                self.stderr.write(self.style.ERROR(e))
            raise CommandError(f'{len(errors)} problem(s)')
        self.stdout.write(self.style.SUCCESS('ok'))
