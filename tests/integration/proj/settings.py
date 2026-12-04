import os

SECRET_KEY = 'integration'
USE_TZ = True
TIME_ZONE = 'UTC'
INSTALLED_APPS = ['django_gobeat', 'django_mqtt_celery_bridge', 'recorder']
DATABASES = {'default': {
    'ENGINE': 'django.db.backends.postgresql',
    'NAME': 'bridge', 'USER': 'bridge', 'PASSWORD': 'bridge',
    'HOST': '127.0.0.1', 'PORT': os.environ.get('PG_PORT', '15440'),
}}
DEFAULT_AUTO_FIELD = 'django.db.models.AutoField'
GOBEAT_CELERY_APP = 'proj.celery_app.app'

CELERY_BROKER_URL = os.environ.get('BROKER_URL', 'redis://127.0.0.1:16390/0')
CELERY_RESULT_BACKEND = None
CELERY_BROKER_CONNECTION_RETRY_ON_STARTUP = True
CELERY_TASK_ROUTES = {'django_mqtt_celery_bridge.dispatch': {'queue': 'mqtt'}}
