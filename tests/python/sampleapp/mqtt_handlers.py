from django_mqtt_celery_bridge import mqtt_handler

calls = []


@mqtt_handler('devices/+device_id/#rest', json=True)
def device(topic, payload, device_id, rest):
    calls.append(('device', topic, payload, device_id, rest))


@mqtt_handler('devices/+/status')
def status(topic, payload):
    calls.append(('status', topic, payload))
