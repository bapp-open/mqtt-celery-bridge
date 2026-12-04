import io

import pytest
from django.core.management import CommandError, call_command

from django_mqtt_celery_bridge import TASK_NAME, Pattern, mqtt_handler, registry
from django_mqtt_celery_bridge.tasks import dispatch
from sampleapp import mqtt_handlers


@pytest.fixture(autouse=True)
def reset_calls():
    mqtt_handlers.calls.clear()
    yield
    mqtt_handlers.calls.clear()


@pytest.mark.parametrize('pattern,topic,expected', [
    ('a/b', 'a/b', {}),
    ('a/b', 'a/b/c', None),
    ('a/+', 'a/b', {}),
    ('a/+', 'a', None),
    ('a/+', 'a/b/c', None),
    ('a/+x', 'a/', {'x': ''}),
    ('a/#', 'a', {}),                 # /# also matches the parent level
    ('a/#', 'a/b/c', {}),
    ('a/#rest', 'a', {'rest': ''}),
    ('a/#rest', 'a/b/c', {'rest': 'b/c'}),
    ('#', 'a/b', {}),
    ('#', '$SYS/x', None),            # $-topics never match a leading wildcard
    ('+/x', '$SYS/x', None),
    ('$SYS/#', '$SYS/x', {}),
    ('+id/+/#', 'd1/s/t', {'id': 'd1'}),
    ('backend/+client_id/#', 'backend/dev1', {'client_id': 'dev1'}),
])
def test_pattern_match(pattern, topic, expected):
    assert Pattern(pattern).match(topic) == expected


@pytest.mark.parametrize('pattern', ['', 'a/#/b', 'a/b#', 'a/x+', 'a/+1bad', 'a/+x/+x', 'a/+topic', 'a/#payload'])
def test_invalid_patterns(pattern):
    with pytest.raises(ValueError):
        Pattern(pattern)


def test_mqtt_filter():
    assert Pattern('devices/+device_id/#rest').mqtt_filter == 'devices/+/#'


def test_handlers_are_discovered_and_the_task_registered():
    from celery import current_app
    assert TASK_NAME in current_app.tasks
    assert {h.name for h in registry.handlers} >= {'sampleapp.mqtt_handlers.device', 'sampleapp.mqtt_handlers.status'}


def test_dispatch_runs_every_matching_handler():
    dispatch('devices/d1/status', '{"up": true}')
    assert mqtt_handlers.calls == [
        ('device', 'devices/d1/status', {'up': True}, 'd1', 'status'),
        ('status', 'devices/d1/status', '{"up": true}'),
    ]


def test_json_handler_skips_payload_that_is_not_json():
    dispatch('devices/d1/status', 'not json')
    assert mqtt_handlers.calls == [('status', 'devices/d1/status', 'not json')]


def test_no_handler_is_logged(caplog):
    dispatch('other/topic', 'x')
    assert 'no mqtt_handler for topic other/topic' in caplog.text


def test_a_failing_handler_does_not_stop_the_others():
    @mqtt_handler('boom/#')
    def boom(topic, payload):
        raise RuntimeError('boom')

    @mqtt_handler('boom/+x')
    def after(topic, payload, x):
        mqtt_handlers.calls.append(('after', x))

    try:
        with pytest.raises(RuntimeError, match='boom'):
            dispatch('boom/1', '')
        assert mqtt_handlers.calls == [('after', '1')]
    finally:
        registry.handlers = [h for h in registry.handlers if not h.name.endswith(('.boom', '.after'))]


def test_reregistering_the_same_function_keeps_one():
    n = len(registry.handlers)
    mqtt_handler('devices/+device_id/#rest', json=True)(mqtt_handlers.device)
    assert len(registry.handlers) == n


@pytest.mark.django_db
def test_check_command():
    from django_gobeat.models import GobeatSettings
    out, err = io.StringIO(), io.StringIO()
    with pytest.raises(CommandError):
        call_command('mqtt_bridge_check', stdout=out, stderr=err)
    assert 'gobeat_sync' in err.getvalue()
    assert 'MQTT_TOPICS=devices/+/#,devices/+/status' in out.getvalue()

    GobeatSettings.objects.create(key='default', version='v1', data={'tasks': {}})
    err = io.StringIO()
    with pytest.raises(CommandError):
        call_command('mqtt_bridge_check', stdout=io.StringIO(), stderr=err)
    assert 'not registered in the settings row' in err.getvalue()

    call_command('gobeat_sync', stdout=io.StringIO())
    out = io.StringIO()
    call_command('mqtt_bridge_check', '--topic', 'devices/d9/status', '--topic', 'x', stdout=out, stderr=io.StringIO())
    text = out.getvalue()
    assert "devices/d9/status: sampleapp.mqtt_handlers.device(device_id='d9', rest='status')" in text
    assert 'x: no handler' in text
    assert f"{TASK_NAME} -> exchange ''" in text
    assert text.rstrip().endswith('ok')
