# mqtt-celery-bridge

Subscribes to MQTT topics and turns every message into a Celery task call,
without a Python process. It replaces the usual `manage.py listen_mqtt`
command (paho-mqtt in a long-running Django process, a few hundred MB of
RSS) with a static Go binary that idles at about 3 MiB.

For every message the bridge sends exactly what Python would send for

```python
dispatch.delay(topic=msg.topic, payload=msg.payload.decode())
```

and the companion Django app, `django-mqtt-celery-bridge` (on PyPI), runs
the handlers you register for that topic in the Celery worker.

The routing, serializer, compression, broker URL and transport options come
from the settings row that [django_gobeat](https://github.com/bapp-open/django-celery-beat-go)
writes (`manage.py gobeat_sync`), so the message is the one your own Celery
app would publish: same queue, exchange, headers and body. The test suite
compares the bridge's messages byte for byte with messages captured from
real Celery (`testdata/golden.jsonl.gz`).

## The Django side: `django-mqtt-celery-bridge`

```
pip install django-mqtt-celery-bridge
```

```python
INSTALLED_APPS = [
    ...,
    'django_gobeat',               # writes the settings row the bridge reads
    'django_mqtt_celery_bridge',
]
```

Handlers live in `<app>/mqtt_handlers.py` (imported at startup, like
`admin.py`). Topic patterns are MQTT filters whose wildcards can be named:
`+name` is one level, `#name` the rest of the topic (last level only).

```python
# devices/mqtt_handlers.py
from django_mqtt_celery_bridge import mqtt_handler

@mqtt_handler('devices/+device_id/#', json=True)
def device_message(topic, payload, device_id):
    ...                      # payload is the decoded JSON

@mqtt_handler('devices/+/status')
def status(topic, payload):
    ...                      # payload is the text
```

The bridge calls the task `django_mqtt_celery_bridge.dispatch(topic, payload)`
for every message (the default `MQTTBRIDGE_TASK`); it runs, in the Celery
worker, every handler whose pattern matches. A handler that raises does not
stop the others; the task then fails with the first error. A topic without
a handler is logged. With `json=True`, a payload that is not JSON is logged
and that handler is skipped.

`manage.py mqtt_bridge_check` lists the handlers, prints the `MQTT_TOPICS`
value that covers them, checks that the task is in the django_gobeat
settings row (the bridge refuses to start without it), and with
`--topic devices/d1/status` shows which handlers a topic runs.

The settings row is written by `manage.py gobeat_sync`, or automatically
after `migrate`. You can also point `MQTTBRIDGE_TASK` at a task of your own
that takes `topic` and `payload`.

## Delivery

- **QoS 1** (default): the bridge acknowledges a message (PUBACK) only after
  the Celery broker accepted the task (Redis: `LPUSH` reply; RabbitMQ:
  publisher confirm). Broker errors are retried with backoff (up to 30 s
  between attempts) for as long as the MQTT session lasts; a message that
  was not acknowledged is redelivered by the MQTT server to the next session
  (`MQTT_CLEAN_SESSION=false`, the default, keeps the session across
  restarts). Delivery is at least once: a task can be sent twice if the
  bridge stops between the broker's reply and the PUBACK.
- **QoS 0**: retried as long as the process runs; lost if it stops.
- Messages above `MQTT_MAX_PAYLOAD` and payloads that are not UTF-8 text are
  acknowledged and dropped (counted in `mqttbridge_messages_dropped_total`).
- Messages are handled one at a time, in order.

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | | PostgreSQL URL of the Django database (reads `django_gobeat_settings`) |
| `MQTTBRIDGE_SETTINGS_FILE` | | Read the settings document from a JSON file instead |
| `MQTTBRIDGE_SETTINGS_KEY` | `default` | Key of the settings row |
| `MQTTBRIDGE_SETTINGS_REFRESH` | `60s` | How often the row's version is re-checked (at most once per message) |
| `MQTTBRIDGE_TASK` | `django_mqtt_celery_bridge.dispatch` | Celery task called with `topic=` and `payload=` |
| `MQTTBRIDGE_BROKER_URL` | from the row | Celery broker URL (`redis://`, `rediss://`, `sentinel://...;sentinel://...`, `amqp://`) |
| `MQTTBRIDGE_BROKER_TRANSPORT_OPTIONS` | from the row | JSON object |
| `MQTTBRIDGE_TIMEZONE` | from the row | Celery timezone (only used for `expires`) |
| `MQTTBRIDGE_PUBLISH_TIMEOUT` | `10s` | One publish attempt |
| `MQTTBRIDGE_HTTP_ADDR` | `:9099` | `/healthz`, `/livez`, `/metrics` |
| `MQTTBRIDGE_LOG_LEVEL` | `info` | `debug` logs every message with its payload |
| `MQTTBRIDGE_LOG_FORMAT` | `json` | or `text` |
| `MQTT_URL` | | **Required.** `mqtt://host[:1883]` or `mqtts://host[:8883]` (also `tcp://`, `ssl://`, `tls://`) |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | from the URL | |
| `MQTT_CLIENT_ID` | | Required with a persistent session |
| `MQTT_TOPICS` | | **Required.** Comma-separated topic filters, e.g. `backend/#` |
| `MQTT_QOS` | `1` | Maximum QoS asked for (0 or 1) |
| `MQTT_CLEAN_SESSION` | `false` | |
| `MQTT_KEEPALIVE` | `60s` | |
| `MQTT_MAX_PAYLOAD` | `8388608` | Bytes |
| `MQTT_TLS_INSECURE` | `false` | Skip certificate verification |

## Endpoints

- `/healthz`: 200 while the MQTT session is up and the Celery broker accepts
  messages, 503 otherwise. Use it as the readiness probe.
- `/livez`: 200 while the process serves HTTP. Use it as the liveness probe:
  restarting the pod does not help when the broker is down.
- `/metrics`: Prometheus text format (`mqttbridge_*`).

The image (`ghcr.io/bapp-open/mqtt-celery-bridge`) is built `FROM scratch`;
`/mqttbridge healthcheck` queries `/healthz` for Docker's `HEALTHCHECK`.

## Kubernetes

```yaml
containers:
  - name: mqtt-bridge
    image: ghcr.io/bapp-open/mqtt-celery-bridge:0.1.0
    env:
      - { name: DATABASE_URL, value: "postgres://django@postgres:5432/django" }
      - { name: PGPASSWORD, valueFrom: { secretKeyRef: { name: db, key: password } } }
      - { name: MQTT_URL, value: "mqtt://mqtt-broker:1883" }
      - { name: MQTT_CLIENT_ID, value: "backend-bridge" }
      - { name: MQTT_TOPICS, value: "backend/#" }
      - { name: MQTT_USERNAME, valueFrom: { secretKeyRef: { name: mqtt, key: username } } }
      - { name: MQTT_PASSWORD, valueFrom: { secretKeyRef: { name: mqtt, key: password } } }
    readinessProbe: { httpGet: { path: /healthz, port: 9099 } }
    livenessProbe: { httpGet: { path: /livez, port: 9099 } }
    resources:
      requests: { cpu: 10m, memory: 16Mi }
      limits: { cpu: 500m, memory: 64Mi }
```

Run one replica per client id: an MQTT server allows one connection per
client id.

## Limits

- MQTT 3.1.1, subscribe only, QoS 0 and 1.
- One Celery task for all topics (`dispatch` then routes by topic, in the worker).
- Celery message protocol 2 with the `json` serializer (as gobeat).

## Changelog

See the [release history](https://github.com/bapp-open/mqtt-celery-bridge/blob/main/CHANGELOG.md) for changes and upgrade notes.

## Development

```
make test          # unit tests, race detector, goroutine leak checks, golden comparison
make pytest        # the Django app
make integration   # Mosquitto + Redis + PostgreSQL in Docker, real gobeat_sync, real Celery worker
make golden        # regenerate testdata/golden.jsonl.gz from real Celery (needs Redis)
```

`internal/celery` (broker, message, settings document, Python JSON) is
copied from [gobeat](https://github.com/bapp-open/django-celery-beat-go)
v0.2.1. The only change is `message.Input.Direct`, which leaves out the
`periodic_task_name` and `celery_beat_task` headers beat adds.

## License

MIT
