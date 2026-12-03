#!/usr/bin/env python
"""Golden file: what real Celery puts on a Redis broker for
``task.delay(topic=..., payload=...)``, the call the bridge stands in for.

For each profile (a Celery configuration) the settings document comes from
django_gobeat's ``build_settings`` - the same code that writes the row the
bridge reads in production - and every case is a real ``delay`` against a
real Redis, with only the non-deterministic inputs pinned: task id, kombu
delivery tag, reply-to id, origin node name and ``app.now``.

Usage: GOLDEN_REDIS_URL=redis://127.0.0.1:6379/5 python gen_golden.py --out ../../testdata/golden.jsonl.gz
"""
import argparse
import gzip
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone

ap = argparse.ArgumentParser()
ap.add_argument('--out', required=True)
ap.add_argument('--cases', type=int, default=150)
ARGS = ap.parse_args()

REDIS_URL = os.environ.get('GOLDEN_REDIS_URL')
if not REDIS_URL:
    sys.exit('GOLDEN_REDIS_URL is required (a Redis database the script may flush)')

import django  # noqa: E402
from django.conf import settings  # noqa: E402

settings.configure(USE_TZ=True, TIME_ZONE='UTC', INSTALLED_APPS=[],
                   DATABASES={})
django.setup()

import celery.app.amqp  # noqa: E402
import celery.app.base  # noqa: E402
import kombu.pools  # noqa: E402
import kombu.transport.virtual.base as vbase  # noqa: E402
import redis  # noqa: E402
from celery import Celery  # noqa: E402
from django_gobeat.resolve import build_settings  # noqa: E402
from kombu import Exchange, Queue  # noqa: E402

TASK = 'bridge.handle'
ORIGIN = 'gen1@golden'
REPLY_TO = '11111111-2222-3333-4444-555555555555'
UTC = timezone.utc

ids = {'task': None, 'tag': None}
celery.app.base.uuid = lambda: ids['task']
vbase.uuid = lambda: ids['tag']
celery.app.amqp.anon_nodename = lambda *a, **k: ORIGIN


def make_app(profile):
    app = Celery('golden_' + profile, broker=REDIS_URL, set_as_current=False)
    c = app.conf
    c.result_backend = None
    c.broker_connection_retry_on_startup = True
    options = {}
    if profile == 'routed':
        # the task is routed to its own queue and carries its own options
        c.task_queues = [Queue('celery'), Queue('mqtt', Exchange('mqtt'), routing_key='mqtt')]
        c.task_routes = {TASK: {'queue': 'mqtt'}}
        c.timezone = 'Europe/Bucharest'
        options = {'ignore_result': True, 'expires': 300, 'time_limit': 60, 'soft_time_limit': 50}
    elif profile == 'strict':
        c.task_create_missing_queues = False
        c.task_queues = [Queue('work', Exchange('work'), routing_key='work',
                               queue_arguments={'x-max-priority': 10})]
        c.task_default_queue = 'work'
        c.task_default_priority = 5
        c.task_queue_max_priority = 10
        c.task_default_delivery_mode = 'transient'
        c.timezone = 'America/New_York'
    elif profile == 'gzip':
        c.task_compression = 'gzip'
    elif profile == 'sentinel_like':
        # what aio-backend sets: the transport options that shape Redis keys
        c.broker_transport_options = {'priority_steps': list(range(10)), 'sep': ':',
                                      'queue_order_strategy': 'priority'}
        c.task_default_priority = 3

    @app.task(name=TASK, **options)
    def handle(topic, payload):  # noqa: ARG001
        pass

    app._local.oid = REPLY_TO
    return app, handle


WORDS = ['backend/dev1/status', 'backend/4f2c9e1d7b8a/up', '', ' ',
         'é', 'ключ', '日本', '😀', "it's", 'q"uote', 'back\\slash', 'tab\there',
         'nl\nhere', '\x7f', '\x01', 'None', 'True']


def rand_text(rng):
    r = rng.random()
    if r < 0.3:
        return rng.choice(WORDS)
    if r < 0.6:
        doc = {'action': rng.choice(['devices.Refresh', 'devices.ShellResult', 'x']),
               'payload': rng.choice([None, {}, {'a': 1, 'b': [1, 2.5, 'ș']},
                                      {'out': 'line1\nline2', 'code': 0}])}
        return json.dumps(doc, ensure_ascii=rng.random() < 0.5)
    if r < 0.7:
        return 'x' * rng.choice([1023, 1024, 1025, 3000])   # saferepr truncation
    return ''.join(rng.choice('abc /#+_-.,:;\'"\\{}[]é😀\n') for _ in range(rng.randint(0, 40)))


def main():
    rcli = redis.Redis.from_url(REDIS_URL)
    rng = random.Random(4242)
    out = gzip.open(ARGS.out, 'wt', compresslevel=9)
    for profile in ['defaults', 'routed', 'strict', 'gzip', 'sentinel_like']:
        kombu.pools.reset()
        rcli.flushdb()
        app, task = make_app(profile)
        doc = build_settings(app)
        doc['broker_url'] = None
        doc['versions'] = {}
        out.write(json.dumps({'profile': profile, 'settings': doc, 'origin': ORIGIN,
                              'reply_to': REPLY_TO, 'task': TASK}, sort_keys=True) + '\n')
        for i in range(ARGS.cases):
            now = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=rng.uniform(0, 3e7))
            app.now = lambda _n=now, _a=app: _n.astimezone(_a.timezone)
            ids['task'] = 'task-%s-%d' % (profile, i)
            ids['tag'] = 'tag-%s-%d' % (profile, i)
            topic, payload = rand_text(rng), rand_text(rng)
            before = {k: rcli.llen(k) for k in rcli.keys('*') if rcli.type(k) == b'list'}
            task.delay(topic=topic, payload=payload)
            pushed = []
            for k in sorted(rcli.keys('*')):
                if rcli.type(k) != b'list':
                    continue
                n = rcli.llen(k) - before.get(k, 0)
                for raw in rcli.lrange(k, 0, n - 1) if n > 0 else []:
                    pushed.append({'key': k.decode(), 'payload': raw.decode()})
            out.write(json.dumps({'profile': profile, 'now': now.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                                  'task_id': ids['task'], 'delivery_tag': ids['tag'],
                                  'topic': topic, 'payload': payload, 'pushed': pushed},
                                 sort_keys=True) + '\n')
        app.close()
    out.close()


main()
