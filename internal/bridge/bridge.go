// Package bridge turns MQTT messages into Celery task messages.
//
// Each message becomes one call of the configured task, as if Python had
// run `task.delay(topic=<topic>, payload=<payload text>)`: the routing,
// serializer and broker come from the settings document django_gobeat
// writes, so the message is the one Celery itself would send.
package bridge

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/broker"
	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/config"
	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/message"
	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/pyjson"
	"github.com/bapp-open/mqtt-celery-bridge/internal/mqtt"
	"github.com/bapp-open/mqtt-celery-bridge/internal/settings"
)

// Publisher is broker.Publisher.
type Publisher = broker.Publisher

// Config wires a Bridge.
type Config struct {
	// Task is the Celery task name called for every message.
	Task string
	// Origin and ReplyTo fill the `origin` header and reply_to property.
	Origin  string
	ReplyTo string

	Source settings.Source
	// Override applies environment overrides to a freshly parsed document.
	Override func(*config.Settings) error
	// NewPublisher opens a publisher for a settings document (broker.New).
	NewPublisher func(*config.Settings) (Publisher, error)

	PublishTimeout time.Duration
	// RefreshEvery is how often the settings version is re-checked (at most
	// once per message; nothing is polled while idle).
	RefreshEvery time.Duration
	// RetryMax caps the wait between publish attempts.
	RetryMax time.Duration

	Log     *slog.Logger
	Metrics *Metrics
	Now     func() time.Time
}

// Bridge publishes one task per MQTT message. It is used from one goroutine.
type Bridge struct {
	cfg     Config
	builder *message.Builder
	pub     Publisher
	version string
	checked time.Time
}

// New loads the settings and checks that the task can be published with
// them, so that a misconfiguration stops the process at start.
func New(ctx context.Context, cfg Config) (*Bridge, error) {
	if cfg.Task == "" {
		return nil, errors.New("no task name")
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = &Metrics{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewPublisher == nil {
		cfg.NewPublisher = broker.New
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = 10 * time.Second
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 30 * time.Second
	}
	b := &Bridge{cfg: cfg}
	data, version, err := cfg.Source.Load(ctx)
	if err != nil {
		return nil, fmt.Errorf("settings: %w", err)
	}
	if err := b.apply(data, version); err != nil {
		return nil, err
	}
	return b, nil
}

// apply parses a settings document, verifies the task against it and swaps
// in a new builder and publisher.
func (b *Bridge) apply(data []byte, version string) error {
	s, err := config.ParseSettings(data)
	if err != nil {
		return err
	}
	if b.cfg.Override != nil {
		if err := b.cfg.Override(s); err != nil {
			return err
		}
	}
	if ti := s.Tasks[b.cfg.Task]; ti == nil || !ti.Registered {
		return fmt.Errorf("task %q is not registered in the Celery app the settings come from (re-run `manage.py gobeat_sync` after deploying it)", b.cfg.Task)
	}
	builder, err := message.NewBuilder(s, b.cfg.Origin, b.cfg.ReplyTo)
	if err != nil {
		return err
	}
	probe, err := b.build(builder, "probe/topic", "{}", uuid4(), b.cfg.Now())
	if err != nil {
		return fmt.Errorf("task %q cannot be published with these settings: %w", b.cfg.Task, err)
	}
	pub, err := b.cfg.NewPublisher(s)
	if err != nil {
		return err
	}
	if b.pub != nil {
		_ = b.pub.Close()
	}
	b.builder, b.pub, b.version, b.checked = builder, pub, version, b.cfg.Now()
	b.cfg.Log.Info("settings loaded", "version", version, "task", b.cfg.Task,
		"exchange", probe.Exchange, "routing_key", probe.RoutingKey)
	return nil
}

func (b *Bridge) refresh(ctx context.Context) {
	if b.cfg.RefreshEvery <= 0 || b.cfg.Now().Sub(b.checked) < b.cfg.RefreshEvery {
		return
	}
	b.checked = b.cfg.Now()
	lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	data, version, err := b.cfg.Source.Load(lctx)
	if err != nil {
		b.cfg.Log.Warn("settings refresh failed; keeping the loaded ones", "err", err)
		return
	}
	if version == b.version {
		return
	}
	if err := b.apply(data, version); err != nil {
		b.cfg.Log.Error("new settings rejected; keeping the loaded ones", "version", version, "err", err)
	}
}

// build renders the task message for one MQTT message.
func (b *Bridge) build(builder *message.Builder, topic, payload, taskID string, now time.Time) (*message.Message, error) {
	kw := pyjson.NewDict()
	kw.Set("topic", pyjson.Str(topic))
	kw.Set("payload", pyjson.Str(payload))
	return builder.Build(message.Input{
		Task:   b.cfg.Task,
		Kwargs: string(pyjson.Dumps(kw)),
		Direct: true,
	}, taskID, now)
}

// Handle publishes the task for m. It returns true when m may be
// acknowledged: the broker accepted the task, or m can never become one
// (dropped and counted). It returns false when it gave up because ctx
// ended or, for a QoS 1 message, the MQTT session ended (the server will
// redeliver it).
func (b *Bridge) Handle(ctx context.Context, m *mqtt.Message, session <-chan struct{}) bool {
	met, log := b.cfg.Metrics, b.cfg.Log
	met.Received.Add(1)
	if m.Truncated {
		met.Drop("too_large")
		log.Warn("message dropped: payload above the limit", "topic", m.Topic, "bytes", m.Size)
		return true
	}
	if !utf8.Valid(m.Payload) {
		met.Drop("invalid_utf8")
		log.Warn("message dropped: payload is not UTF-8 text", "topic", m.Topic, "bytes", len(m.Payload))
		return true
	}
	b.refresh(ctx)
	msg, err := b.build(b.builder, m.Topic, string(m.Payload), uuid4(), b.cfg.Now())
	if err != nil {
		met.Drop("build_error")
		log.Error("message dropped: task message could not be built", "topic", m.Topic, "err", err)
		return true
	}
	if m.QoS == 0 {
		session = nil // QoS 0 is never redelivered: keep trying past the session
	}
	wait := 500 * time.Millisecond
	for attempt := 1; ; attempt++ {
		pctx, cancel := context.WithTimeout(ctx, b.cfg.PublishTimeout)
		err := b.pub.Publish(pctx, msg)
		cancel()
		if err == nil {
			met.published(b.cfg.Now())
			log.Debug("task published", "topic", m.Topic, "task_id", msg.TaskID, "qos", m.QoS, "attempts", attempt, "payload", string(m.Payload))
			return true
		}
		met.PublishErrors.Add(1)
		met.failing.Store(true)
		log.Warn("publish failed; retrying", "topic", m.Topic, "task_id", msg.TaskID, "attempt", attempt, "retry_in", wait, "err", err)
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return false
		case <-session:
			t.Stop()
			log.Warn("MQTT session ended before the task was published; the server redelivers the message", "topic", m.Topic)
			return false
		case <-t.C:
		}
		if wait *= 2; wait > b.cfg.RetryMax {
			wait = b.cfg.RetryMax
		}
	}
}

// Close releases the publisher and the settings source.
func (b *Bridge) Close() {
	if b.pub != nil {
		_ = b.pub.Close()
	}
	_ = b.cfg.Source.Close()
}

// Run keeps an MQTT session open and handles its messages until ctx ends.
func (b *Bridge) Run(ctx context.Context, o mqtt.Options) {
	met, log := b.cfg.Metrics, b.cfg.Log
	wait := time.Second
	for ctx.Err() == nil {
		conn, err := mqtt.Dial(ctx, o)
		if err != nil {
			log.Error("MQTT connect failed", "addr", o.Addr, "retry_in", wait, "err", err)
			if !sleep(ctx, wait) {
				return
			}
			if wait *= 2; wait > 30*time.Second {
				wait = 30 * time.Second
			}
			continue
		}
		wait = time.Second
		met.Connects.Add(1)
		met.SetConnected(true)
		log.Info("MQTT connected", "addr", o.Addr, "client_id", o.ClientID, "session_present", conn.SessionPresent, "granted_qos", grantedQoS(conn.Granted))
		err = b.consume(ctx, conn)
		met.SetConnected(false)
		_ = conn.Close()
		if ctx.Err() != nil {
			return
		}
		log.Warn("MQTT session ended; reconnecting", "err", err)
		if !sleep(ctx, wait) {
			return
		}
	}
}

func (b *Bridge) consume(ctx context.Context, conn *mqtt.Conn) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case m, ok := <-conn.Messages():
			if !ok {
				return conn.Err()
			}
			if !b.Handle(ctx, m, conn.Done()) {
				if ctx.Err() != nil {
					return nil
				}
				return conn.Err()
			}
			if err := conn.Ack(m); err != nil {
				return err
			}
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func uuid4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// NewReplyTo returns a reply_to value (Celery.thread_oid is a uuid4).
func NewReplyTo() string { return uuid4() }

func grantedQoS(g []byte) []int {
	out := make([]int, len(g))
	for i, q := range g {
		out[i] = int(q)
	}
	return out
}
