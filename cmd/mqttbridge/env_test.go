package main

import (
	"strings"
	"testing"
	"time"

	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/config"
)

func lookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func base() map[string]string {
	return map[string]string{
		"DATABASE_URL":    "postgres://u@db/django",
		"MQTTBRIDGE_TASK": "app.tasks.handle",
		"MQTT_URL":        "mqtt://broker.local",
		"MQTT_CLIENT_ID":  "bridge",
		"MQTT_TOPICS":     "backend/#, other/+/x ,",
	}
}

func TestLoadEnvDefaults(t *testing.T) {
	e, err := loadEnv(lookup(base()))
	if err != nil {
		t.Fatal(err)
	}
	if e.MQTT.Addr != "broker.local:1883" || e.MQTT.TLSConfig != nil || e.MQTT.CleanSession {
		t.Errorf("mqtt %+v", e.MQTT)
	}
	if len(e.MQTT.Subscriptions) != 2 || e.MQTT.Subscriptions[1].Topic != "other/+/x" || e.MQTT.Subscriptions[0].QoS != 1 {
		t.Errorf("subscriptions %+v", e.MQTT.Subscriptions)
	}
	if e.MQTT.Username != nil || e.MQTT.Password != nil {
		t.Error("credentials without being configured")
	}
	m := base()
	delete(m, "MQTTBRIDGE_TASK")
	if d, _ := loadEnv(lookup(m)); d.Task != "django_mqtt_celery_bridge.dispatch" {
		t.Errorf("default task %q", d.Task)
	}
	if e.SettingsRefresh != time.Minute || e.MQTT.KeepAlive != time.Minute || e.HTTPAddr != ":9099" {
		t.Errorf("defaults %+v", e)
	}
}

func TestLoadEnvTLSAndCredentials(t *testing.T) {
	m := base()
	m["MQTT_URL"] = "mqtts://url-user:url-pass@broker.local"
	m["MQTT_PASSWORD"] = "env-pass"
	m["MQTT_QOS"] = "0"
	e, err := loadEnv(lookup(m))
	if err != nil {
		t.Fatal(err)
	}
	if e.MQTT.Addr != "broker.local:8883" || e.MQTT.TLSConfig == nil {
		t.Errorf("tls %+v", e.MQTT)
	}
	if *e.MQTT.Username != "url-user" || *e.MQTT.Password != "env-pass" {
		t.Errorf("credentials %q %q", *e.MQTT.Username, *e.MQTT.Password)
	}
	if e.MQTT.Subscriptions[0].QoS != 0 {
		t.Error("qos")
	}
}

func TestLoadEnvErrors(t *testing.T) {
	for name, c := range map[string]struct {
		set  map[string]string
		drop string
		want string
	}{
		"no settings source": {drop: "DATABASE_URL", want: "DATABASE_URL"},
		"no url":             {drop: "MQTT_URL", want: "MQTT_URL is required"},
		"no topics":          {drop: "MQTT_TOPICS", want: "MQTT_TOPICS"},
		"no client id":       {drop: "MQTT_CLIENT_ID", want: "MQTT_CLIENT_ID"},
		"bad scheme":         {set: map[string]string{"MQTT_URL": "ws://x"}, want: "not supported"},
		"qos 2":              {set: map[string]string{"MQTT_QOS": "2"}, want: "MQTT_QOS"},
		"bad duration":       {set: map[string]string{"MQTT_KEEPALIVE": "soon"}, want: "MQTT_KEEPALIVE"},
		"bad bool":           {set: map[string]string{"MQTT_CLEAN_SESSION": "maybe"}, want: "MQTT_CLEAN_SESSION"},
	} {
		m := base()
		delete(m, c.drop)
		for k, v := range c.set {
			m[k] = v
		}
		if _, err := loadEnv(lookup(m)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	m := base()
	delete(m, "MQTT_CLIENT_ID")
	m["MQTT_CLEAN_SESSION"] = "true"
	if _, err := loadEnv(lookup(m)); err != nil {
		t.Errorf("clean session without client id: %v", err)
	}
}

func TestOverride(t *testing.T) {
	m := base()
	m["MQTTBRIDGE_BROKER_URL"] = "redis://other:6379/2"
	m["MQTTBRIDGE_BROKER_TRANSPORT_OPTIONS"] = `{"sep": ":"}`
	e, err := loadEnv(lookup(m))
	if err != nil {
		t.Fatal(err)
	}
	s := &config.Settings{}
	if err := e.override(s); err != nil {
		t.Fatal(err)
	}
	if *s.BrokerURL != "redis://other:6379/2" || s.BrokerTransportOptions["sep"] != ":" {
		t.Errorf("override %+v", s)
	}
	e.BrokerTransportOptions = "{"
	if err := e.override(s); err == nil {
		t.Error("bad JSON accepted")
	}
}
