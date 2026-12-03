package bridge

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics are the bridge's counters, rendered in the Prometheus text format.
type Metrics struct {
	Received      atomic.Int64
	Published     atomic.Int64
	PublishErrors atomic.Int64
	Connects      atomic.Int64
	connected     atomic.Bool
	failing       atomic.Bool // the last publish attempt failed
	lastPublished atomic.Int64

	mu      sync.Mutex
	dropped map[string]int64
}

// Drop counts a message that was acknowledged without being published.
func (m *Metrics) Drop(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dropped == nil {
		m.dropped = map[string]int64{}
	}
	m.dropped[reason]++
}

// Dropped returns the drop count for reason.
func (m *Metrics) Dropped(reason string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dropped[reason]
}

// SetConnected records whether the MQTT session is up.
func (m *Metrics) SetConnected(v bool) { m.connected.Store(v) }

// Healthy is true while the MQTT session is up and the Celery broker is
// accepting messages.
func (m *Metrics) Healthy() (bool, string) {
	if !m.connected.Load() {
		return false, "mqtt not connected"
	}
	if m.failing.Load() {
		return false, "celery broker publish failing"
	}
	return true, "ok"
}

// Write renders the metrics.
func (m *Metrics) Write(w io.Writer) {
	b2i := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	fmt.Fprintf(w, "# HELP mqttbridge_messages_received_total MQTT messages received.\n# TYPE mqttbridge_messages_received_total counter\nmqttbridge_messages_received_total %d\n", m.Received.Load())
	fmt.Fprintf(w, "# HELP mqttbridge_tasks_published_total Celery task messages accepted by the broker.\n# TYPE mqttbridge_tasks_published_total counter\nmqttbridge_tasks_published_total %d\n", m.Published.Load())
	fmt.Fprintf(w, "# HELP mqttbridge_publish_errors_total Failed publish attempts (each is retried).\n# TYPE mqttbridge_publish_errors_total counter\nmqttbridge_publish_errors_total %d\n", m.PublishErrors.Load())
	fmt.Fprintf(w, "# HELP mqttbridge_mqtt_connects_total MQTT sessions established.\n# TYPE mqttbridge_mqtt_connects_total counter\nmqttbridge_mqtt_connects_total %d\n", m.Connects.Load())
	fmt.Fprintf(w, "# HELP mqttbridge_mqtt_connected Whether the MQTT session is up.\n# TYPE mqttbridge_mqtt_connected gauge\nmqttbridge_mqtt_connected %d\n", b2i(m.connected.Load()))
	fmt.Fprintf(w, "# HELP mqttbridge_last_publish_timestamp_seconds Time of the last successful publish.\n# TYPE mqttbridge_last_publish_timestamp_seconds gauge\nmqttbridge_last_publish_timestamp_seconds %d\n", m.lastPublished.Load())
	fmt.Fprintf(w, "# HELP mqttbridge_messages_dropped_total Messages acknowledged without a task, by reason.\n# TYPE mqttbridge_messages_dropped_total counter\n")
	m.mu.Lock()
	reasons := make([]string, 0, len(m.dropped))
	for r := range m.dropped {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	for _, r := range reasons {
		fmt.Fprintf(w, "mqttbridge_messages_dropped_total{reason=%q} %d\n", r, m.dropped[r])
	}
	m.mu.Unlock()
}

func (m *Metrics) published(now time.Time) {
	m.Published.Add(1)
	m.failing.Store(false)
	m.lastPublished.Store(now.Unix())
}
