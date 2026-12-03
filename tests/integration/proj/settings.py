import os

SECRET_KEY = 'integration'
USE_TZ = True
TIME_ZONE = 'UTC'
INSTALLED_APPS = ['django_gobeat']
DATABASES = {'default': {
    'ENGINE': 'django.db.backends.postgresql',
    'NAME': 'bridge', 'USER': 'bridge', 'PASSWORD': 'bridge',
    'HOST': '127.0.0.1', 'PORT': os.environ.get('PG_PORT', '15440'),
}}
DEFAULT_AUTO_FIELD = 'django.db.models.AutoField'
GOBEAT_CELERY_APP = 'proj.celery_app.app'
