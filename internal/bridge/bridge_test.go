package bridge

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/config"
	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/message"
	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/pyjson"
	"github.com/bapp-open/mqtt-celery-bridge/internal/mqtt"
)

// settingsDoc returns the settings document of a golden profile.
func settingsDoc(t *testing.T, profile string) []byte {
	t.Helper()
	f, err := os.Open("../../testdata/golden.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var h goldenHeader
		if json.Unmarshal(sc.Bytes(), &h) == nil && h.Profile == profile && h.Settings != nil {
			return h.Settings
		}
	}
	t.Fatalf("no settings for profile %s", profile)
	return nil
}

type fakeSource struct {
	mu      sync.Mutex
	data    []byte
	version string
	err     error
	loads   int
}

func (s *fakeSource) Load(context.Context) ([]byte, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loads++
	return s.data, s.version, s.err
}
func (s *fakeSource) Close() error { return nil }

type fakePub struct {
	mu     sync.Mutex
	fail   int // fail this many publishes first
	err    error
	got    []*message.Message
	closed bool
}

func (p *fakePub) Publish(_ context.Context, m *message.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail > 0 {
		p.fail--
		return p.err
	}
	p.got = append(p.got, m)
	return nil
}
func (p *fakePub) Close() error { p.mu.Lock(); p.closed = true; p.mu.Unlock(); return nil }

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newBridge(t *testing.T, src *fakeSource, pubs ...*fakePub) (*Bridge, *clock) {
	t.Helper()
	clk := &clock{t: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	i := 0
	b, err := New(context.Background(), Config{
		Task: "bridge.handle", Origin: "gen1@test", ReplyTo: "r",
		Source: src, RefreshEvery: time.Minute, RetryMax: 20 * time.Millisecond,
		NewPublisher: func(*config.Settings) (Publisher, error) {
			p := pubs[i]
			i++
			return p, nil
		},
		Log: quiet(), Now: clk.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b, clk
}

func kwargsOf(t *testing.T, m *message.Message) (topic, payload string) {
	t.Helper()
	v, err := pyjson.Loads(string(m.Body))
	if err != nil {
		t.Fatal(err)
	}
	kw := v.(*pyjson.List).Items[1].(*pyjson.Dict)
	tv, _ := kw.Get("topic")
	pv, _ := kw.Get("payload")
	return string(tv.(pyjson.Str)), string(pv.(pyjson.Str))
}

func TestNewRefusesUnknownTask(t *testing.T) {
	_, err := New(context.Background(), Config{
		Task: "no.such.task", Source: &fakeSource{data: settingsDoc(t, "defaults"), version: "1"},
		NewPublisher: func(*config.Settings) (Publisher, error) { return &fakePub{}, nil }, Log: quiet(),
	})
	if err == nil || !strings.Contains(err.Error(), "not registered") {
		t.Fatalf("got %v", err)
	}
}

func TestNewReportsMissingSettings(t *testing.T) {
	_, err := New(context.Background(), Config{Task: "bridge.handle", Source: &fakeSource{err: errors.New("boom")}, Log: quiet()})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("got %v", err)
	}
}

func TestHandlePublishes(t *testing.T) {
	pub := &fakePub{}
	b, _ := newBridge(t, &fakeSource{data: settingsDoc(t, "routed"), version: "1"}, pub)
	m := &mqtt.Message{Topic: "backend/dev1/up", Payload: []byte(`{"action":"x","payload":{"é":1}}`), QoS: 1, PacketID: 4}
	if !b.Handle(context.Background(), m, nil) {
		t.Fatal("not acknowledged")
	}
	if len(pub.got) != 1 {
		t.Fatalf("%d published", len(pub.got))
	}
	got := pub.got[0]
	if got.Task != "bridge.handle" || got.RoutingKey != "mqtt" {
		t.Errorf("task %q routing key %q", got.Task, got.RoutingKey)
	}
	if _, ok := got.Headers.Get("periodic_task_name"); ok {
		t.Error("beat header on a direct call")
	}
	if topic, payload := kwargsOf(t, got); topic != m.Topic || payload != string(m.Payload) {
		t.Errorf("kwargs topic=%q payload=%q", topic, payload)
	}
	if b.cfg.Metrics.Published.Load() != 1 {
		t.Error("published not counted")
	}
}

func TestHandleDrops(t *testing.T) {
	pub := &fakePub{}
	b, _ := newBridge(t, &fakeSource{data: settingsDoc(t, "defaults"), version: "1"}, pub)
	for reason, m := range map[string]*mqtt.Message{
		"too_large":    {Topic: "t", Truncated: true, Size: 99, QoS: 1, PacketID: 1},
		"invalid_utf8": {Topic: "t", Payload: []byte{0xff, 0xfe}, QoS: 1, PacketID: 2},
	} {
		if !b.Handle(context.Background(), m, nil) {
			t.Errorf("%s: not acknowledged", reason)
		}
		if b.cfg.Metrics.Dropped(reason) != 1 {
			t.Errorf("%s: not counted", reason)
		}
	}
	if len(pub.got) != 0 {
		t.Errorf("%d published", len(pub.got))
	}
}

func TestHandleRetriesUntilTheBrokerAccepts(t *testing.T) {
	pub := &fakePub{fail: 3, err: errors.New("connection refused")}
	b, _ := newBridge(t, &fakeSource{data: settingsDoc(t, "defaults"), version: "1"}, pub)
	if !b.Handle(context.Background(), &mqtt.Message{Topic: "t", Payload: []byte("p"), QoS: 1, PacketID: 1}, make(chan struct{})) {
		t.Fatal("not acknowledged")
	}
	if len(pub.got) != 1 || b.cfg.Metrics.PublishErrors.Load() != 3 {
		t.Errorf("published %d, errors %d", len(pub.got), b.cfg.Metrics.PublishErrors.Load())
	}
	if ok, why := b.cfg.Metrics.Healthy(); ok || why != "mqtt not connected" {
		t.Errorf("health after recovery: %v %q", ok, why)
	}
}

func TestQoS1GivesUpWhenTheSessionEnds(t *testing.T) {
	pub := &fakePub{fail: 1 << 30, err: errors.New("down")}
	b, _ := newBridge(t, &fakeSource{data: settingsDoc(t, "defaults"), version: "1"}, pub)
	session := make(chan struct{})
	time.AfterFunc(50*time.Millisecond, func() { close(session) })
	if b.Handle(context.Background(), &mqtt.Message{Topic: "t", Payload: []byte("p"), QoS: 1, PacketID: 1}, session) {
		t.Fatal("acknowledged a message that was never published")
	}
	b.cfg.Metrics.SetConnected(true)
	if ok, why := b.cfg.Metrics.Healthy(); ok || !strings.Contains(why, "publish failing") {
		t.Errorf("health: %v %q", ok, why)
	}
}

func TestQoS0KeepsTryingPastTheSession(t *testing.T) {
	pub := &fakePub{fail: 5, err: errors.New("down")}
	b, _ := newBridge(t, &fakeSource{data: settingsDoc(t, "defaults"), version: "1"}, pub)
	session := make(chan struct{})
	close(session) // already gone: QoS 0 is never redelivered
	if !b.Handle(context.Background(), &mqtt.Message{Topic: "t", Payload: []byte("p")}, session) {
		t.Fatal("QoS 0 message abandoned")
	}
	if len(pub.got) != 1 {
		t.Errorf("published %d", len(pub.got))
	}
}

func TestHandleStopsOnShutdown(t *testing.T) {
	pub := &fakePub{fail: 1 << 30, err: errors.New("down")}
	b, _ := newBridge(t, &fakeSource{data: settingsDoc(t, "defaults"), version: "1"}, pub)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	if b.Handle(ctx, &mqtt.Message{Topic: "t", Payload: []byte("p")}, nil) {
		t.Fatal("acknowledged after shutdown")
	}
}

func TestSettingsRefresh(t *testing.T) {
	src := &fakeSource{data: settingsDoc(t, "defaults"), version: "1"}
	p1, p2 := &fakePub{}, &fakePub{}
	b, clk := newBridge(t, src, p1, p2)
	msg := func() *mqtt.Message { return &mqtt.Message{Topic: "t", Payload: []byte("p")} }

	b.Handle(context.Background(), msg(), nil) // within RefreshEvery: no reload
	if src.loads != 1 {
		t.Fatalf("loads %d", src.loads)
	}

	clk.t = clk.t.Add(2 * time.Minute) // same version: nothing changes
	b.Handle(context.Background(), msg(), nil)
	if src.loads != 2 || len(p1.got) != 2 {
		t.Fatalf("loads %d, p1 %d", src.loads, len(p1.got))
	}

	clk.t = clk.t.Add(2 * time.Minute) // a broken database keeps the old settings
	src.err = errors.New("db down")
	b.Handle(context.Background(), msg(), nil)
	if len(p1.got) != 3 {
		t.Fatalf("p1 %d", len(p1.got))
	}

	clk.t = clk.t.Add(2 * time.Minute) // new version: new routing, new publisher
	src.err, src.data, src.version = nil, settingsDoc(t, "routed"), "2"
	b.Handle(context.Background(), msg(), nil)
	if !p1.closed || len(p2.got) != 1 || p2.got[0].RoutingKey != "mqtt" {
		t.Fatalf("p1 closed %v, p2 %d", p1.closed, len(p2.got))
	}

	clk.t = clk.t.Add(2 * time.Minute) // a version without the task is refused
	var doc map[string]any
	_ = json.Unmarshal(settingsDoc(t, "defaults"), &doc)
	delete(doc["tasks"].(map[string]any), "bridge.handle")
	src.data, _ = json.Marshal(doc)
	src.version = "3"
	b.Handle(context.Background(), msg(), nil)
	if len(p2.got) != 2 || b.version != "2" {
		t.Fatalf("p2 %d version %s", len(p2.got), b.version)
	}
}

func TestMetricsText(t *testing.T) {
	m := &Metrics{}
	m.Received.Add(3)
	m.Drop("too_large")
	var sb strings.Builder
	m.Write(&sb)
	for _, want := range []string{"mqttbridge_messages_received_total 3", `mqttbridge_messages_dropped_total{reason="too_large"} 1`, "mqttbridge_mqtt_connected 0"} {
		if !strings.Contains(sb.String(), want) {
			t.Errorf("missing %q in\n%s", want, sb.String())
		}
	}
}
