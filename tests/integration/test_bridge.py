"""End to end: MQTT -> mqttbridge -> Redis -> real Celery worker.

The settings row is written by django_gobeat's real `gobeat_sync` into
PostgreSQL; the bridge reads it from there. Run with `make integration`.
"""
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

import paho.mqtt.client as mqtt
import pytest
import redis

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, '..', '..'))
BIN = os.path.join(ROOT, 'bin', 'mqttbridge')
COMPOSE = ['docker', 'compose', '-p', 'mqttbridge-it', '-f', os.path.join(HERE, 'docker-compose.yml')]
HTTP = '127.0.0.1:19099'
ENV = dict(os.environ, DJANGO_SETTINGS_MODULE='proj.settings', PYTHONPATH=HERE + os.pathsep + ROOT)
BRIDGE_ENV = dict(
    os.environ,
    DATABASE_URL='postgres://bridge:bridge@127.0.0.1:15440/bridge?sslmode=disable',
    MQTT_URL='mqtt://127.0.0.1:18830',
    MQTT_CLIENT_ID='bridge-it',
    MQTT_TOPICS='backend/#',
    MQTT_KEEPALIVE='5s',
    MQTTBRIDGE_HTTP_ADDR=HTTP,
    MQTTBRIDGE_LOG_FORMAT='text',
    MQTTBRIDGE_LOG_LEVEL='debug',
)
results = redis.Redis(host='127.0.0.1', port=16390, db=1)


def wait_for(pred, timeout=30, what='condition'):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if pred():
                return
        except Exception:  # noqa: BLE001 - not up yet
            pass
        time.sleep(0.2)
    raise AssertionError('timed out waiting for ' + what)


def health():
    try:
        with urllib.request.urlopen('http://%s/healthz' % HTTP, timeout=2) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def start_bridge():
    p = subprocess.Popen([BIN], env=BRIDGE_ENV, stdout=sys.stderr, stderr=sys.stderr)
    wait_for(lambda: health() == 200, what='bridge healthy')
    return p


def stop(p):
    p.send_signal(signal.SIGTERM)
    assert p.wait(timeout=15) == 0


@pytest.fixture(scope='session', autouse=True)
def stack():
    subprocess.run(COMPOSE + ['up', '-d', '--wait'], check=True)
    try:
        wait_for(lambda: results.ping(), what='redis')
        py = sys.executable
        wait_for(lambda: subprocess.run([py, '-m', 'django', 'migrate', '--noinput'], cwd=HERE,
                                        env=ENV, capture_output=True).returncode == 0,
                 timeout=60, what='postgres + migrate')
        subprocess.run([py, '-m', 'django', 'gobeat_sync'], cwd=HERE, env=ENV, check=True)
        subprocess.run([py, '-m', 'django', 'mqtt_bridge_check'], cwd=HERE, env=ENV, check=True)
        worker = subprocess.Popen([py, '-m', 'celery', '-A', 'proj', 'worker', '-Q', 'mqtt', '-P', 'solo',
                                   '--without-gossip', '--without-mingle', '-l', 'WARNING'],
                                  cwd=HERE, env=ENV)
        bridge = {'p': start_bridge()}
        yield bridge
        if bridge['p'].poll() is None:
            stop(bridge['p'])
        worker.terminate()
        worker.wait(timeout=15)
    finally:
        subprocess.run(COMPOSE + ['down', '-v'], check=False)


@pytest.fixture
def publisher():
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='device-sim')
    c.connect('127.0.0.1', 18830)
    c.loop_start()
    yield c
    c.loop_stop()
    c.disconnect()


def received(n, timeout=30):
    wait_for(lambda: results.llen('received') >= n, timeout=timeout, what='%d tasks' % n)
    return [json.loads(x) for x in results.lrange('received', 0, -1)]


def publish(c, items, qos=1):
    for topic, payload in items:
        c.publish(topic, payload.encode('utf-8'), qos=qos).wait_for_publish(5)


MESSAGES = [
    ('backend/4f2c9e1d7b8a/up', json.dumps({'action': 'devices.Refresh', 'payload': {'v': 1}})),
    ('backend/dev2', json.dumps({'action': 'devices.ShellResult', 'payload': {'out': 'l1\nl2 ș 😀'}}, ensure_ascii=False)),
    ('backend/dev3/x', ''),
    ('backend/dev4', 'not json at all "quoted" \\ back'),
    ('backend/dev5', 'x' * 5000),
]


def test_every_message_reaches_the_worker(publisher):
    results.delete('received')
    publish(publisher, MESSAGES[:3], qos=1)
    publish(publisher, MESSAGES[3:], qos=0)
    got = received(len(MESSAGES))
    assert got == [{'topic': t, 'payload': p, 'client_id': t.split('/')[1]} for t, p in MESSAGES]


def test_broker_outage_is_retried(publisher):
    results.delete('received')
    subprocess.run(COMPOSE + ['stop', 'redis'], check=True)
    try:
        publish(publisher, [('backend/outage', 'during the outage')], qos=1)
        wait_for(lambda: health() == 503, what='unhealthy while the broker is down')
    finally:
        subprocess.run(COMPOSE + ['start', 'redis'], check=True)
    got = received(1, timeout=60)
    assert got == [{'topic': 'backend/outage', 'payload': 'during the outage', 'client_id': 'outage'}]
    wait_for(lambda: health() == 200, what='healthy again')


def test_messages_sent_while_the_bridge_is_down_are_delivered(stack, publisher):
    results.delete('received')
    stop(stack['p'])
    publish(publisher, [('backend/offline/%d' % i, 'queued %d' % i) for i in range(5)], qos=1)
    stack['p'] = start_bridge()
    got = received(5)
    assert got == [{'topic': 'backend/offline/%d' % i, 'payload': 'queued %d' % i, 'client_id': 'offline'} for i in range(5)]
