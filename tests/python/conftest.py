import os
import sys

import django
from django.conf import settings

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, os.path.dirname(__file__))


def pytest_configure():
    settings.configure(
        USE_TZ=True, TIME_ZONE='UTC', SECRET_KEY='x',
        INSTALLED_APPS=['django.contrib.contenttypes', 'django_gobeat', 'django_mqtt_celery_bridge', 'sampleapp'],
        DATABASES={'default': {'ENGINE': 'django.db.backends.sqlite3', 'NAME': ':memory:'}},
        DEFAULT_AUTO_FIELD='django.db.models.BigAutoField',
        GOBEAT_AUTO_SYNC=False,
    )
    from celery import Celery
    Celery('tests', broker='memory://', set_as_current=True)
    django.setup()
    from django.core.management import call_command
    call_command('migrate', verbosity=0)
