"""Records every message in Redis (list `received`) so that the test can
compare it with what was published on MQTT."""
import json
import os

import redis

from django_mqtt_celery_bridge import mqtt_handler

_r = redis.Redis.from_url(os.environ.get('RESULTS_URL', 'redis://127.0.0.1:16390/1'))


@mqtt_handler('backend/+client_id/#')
def record(topic, payload, client_id):
    _r.rpush('received', json.dumps({'topic': topic, 'payload': payload, 'client_id': client_id}))
