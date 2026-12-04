# mqtt-celery-bridge - everything CI does is reachable from here.
PYTHON  ?= python3
VENV    ?= .venv
PY      := $(VENV)/bin/python
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
GOLDEN_REDIS_URL ?= redis://127.0.0.1:6379/5
export GOLDEN_REDIS_URL

.PHONY: ci build test pytest golden integration venv docker vendor

## ci: unit tests (race + goroutine leak checks), golden comparison, end to end
ci: test pytest integration

build:
	CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o bin/mqttbridge ./cmd/mqttbridge

## test: unit tests and the comparison with messages captured from real Celery
test:
	test -z "$$(gofmt -l cmd internal)"
	go vet ./...
	@# the image has no /usr/share/zoneinfo: the binary must embed the time zone database
	go list -deps ./cmd/mqttbridge | grep -qx time/tzdata || (echo "cmd/mqttbridge must import time/tzdata" >&2; exit 1)
	go test -race -count=1 ./...

## pytest: the Django app (handlers, dispatch task, mqtt_bridge_check)
pytest: venv
	cd tests/python && ../../$(PY) -m pytest -q -p no:cacheprovider

venv: $(PY)
$(PY):
	$(PYTHON) -m venv $(VENV)
	$(VENV)/bin/pip install -q -r tests/requirements.txt

## golden: regenerate testdata/golden.jsonl.gz from real Celery (needs a Redis at GOLDEN_REDIS_URL; that database is flushed)
golden: venv
	cd tests/differential && ../../$(PY) -W ignore gen_golden.py --out ../../testdata/golden.jsonl.gz

## integration: Mosquitto, Redis and PostgreSQL in Docker; Django (gobeat_sync), a Celery worker and the bridge on the host
integration: build venv
	cd tests/integration && ../../$(PY) -m pytest -x -q -p no:cacheprovider

vendor:
	go mod tidy
	go mod vendor

docker:
	docker build --build-arg VERSION=$(VERSION) -t mqtt-celery-bridge:$(VERSION) .
