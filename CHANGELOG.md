# Changelog

## [0.2.2] - 2026-12-18

### Security

- Updated the Go toolchain to 1.27.5 and the minimum Go version to 1.26.12.
  Rebuild or replace `mqttbridge` to pick up the `net/http` fixes for
  [GO-2026-7049](https://pkg.go.dev/vuln/GO-2026-7049),
  [GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051) and
  [GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052).
- Updated the Python package and test requirements to include the
  [December Django security fixes](https://www.djangoproject.com/weblog/2026/dec/02/security-releases/).
  If you pin Django, use at least 5.2.20, 6.0.11 or 6.1.4 within your series.

## [0.2.1] - 2026-12-04

- Embedded the time zone database in the binary so the minimal container
  image can start with project time zones such as `Europe/Bucharest`.

## [0.2.0] - 2026-12-04

- Published `django-mqtt-celery-bridge` on PyPI. The Django app discovers
  `mqtt_handler` functions, dispatches messages to matching handlers and
  provides the `mqtt_bridge_check` management command.

## [0.1.0] - 2026-12-04

- Released the Go bridge. It subscribes to MQTT topics and publishes a Celery
  task for each incoming message using the settings written by `gobeat_sync`.

[0.2.2]: https://github.com/bapp-open/mqtt-celery-bridge/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/bapp-open/mqtt-celery-bridge/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/bapp-open/mqtt-celery-bridge/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/bapp-open/mqtt-celery-bridge/releases/tag/v0.1.0
