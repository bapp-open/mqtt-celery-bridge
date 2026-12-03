"""The Celery app of the integration test. The task records every call in
Redis (list `received`) so that the test can compare it with what was
published on MQTT."""
import json
import os

import redis
from celery import Celery

BROKER = os.environ.get('BROKER_URL', 'redis://127.0.0.1:16390/0')
app = Celery('proj', broker=BROKER)
app.conf.result_backend = None
app.conf.task_routes = {'bridge.handle': {'queue': 'mqtt'}}
app.conf.broker_connection_retry_on_startup = True

_r = redis.Redis.from_url(BROKER.rsplit('/', 1)[0] + '/1')


@app.task(name='bridge.handle', ignore_result=True)
def handle(topic, payload):
    _r.rpush('received', json.dumps({'topic': topic, 'payload': payload}))
