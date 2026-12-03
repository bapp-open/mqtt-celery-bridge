package main

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/config"
	"github.com/bapp-open/mqtt-celery-bridge/internal/mqtt"
)

// env is the process configuration, read from environment variables.
type env struct {
	DatabaseURL     string
	SettingsKey     string
	SettingsFile    string
	SettingsRefresh time.Duration

	BrokerURL              string
	BrokerTransportOptions string
	Timezone               string

	Task           string
	PublishTimeout time.Duration
	HTTPAddr       string
	LogLevel       string
	LogFormat      string

	MQTT mqtt.Options
}

func getenv(lookup func(string) (string, bool), key, def string) string {
	if v, ok := lookup(key); ok && v != "" {
		return v
	}
	return def
}

func parseBool(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "", "0", "false", "no", "off":
		return false, nil
	}
	return false, fmt.Errorf("not a boolean: %q", v)
}

func loadEnv(lookup func(string) (string, bool)) (*env, error) {
	e := &env{
		DatabaseURL:            getenv(lookup, "DATABASE_URL", ""),
		SettingsKey:            getenv(lookup, "MQTTBRIDGE_SETTINGS_KEY", "default"),
		SettingsFile:           getenv(lookup, "MQTTBRIDGE_SETTINGS_FILE", ""),
		BrokerURL:              getenv(lookup, "MQTTBRIDGE_BROKER_URL", ""),
		BrokerTransportOptions: getenv(lookup, "MQTTBRIDGE_BROKER_TRANSPORT_OPTIONS", ""),
		Timezone:               getenv(lookup, "MQTTBRIDGE_TIMEZONE", ""),
		Task:                   getenv(lookup, "MQTTBRIDGE_TASK", ""),
		HTTPAddr:               getenv(lookup, "MQTTBRIDGE_HTTP_ADDR", ":9099"),
		LogLevel:               getenv(lookup, "MQTTBRIDGE_LOG_LEVEL", "info"),
		LogFormat:              getenv(lookup, "MQTTBRIDGE_LOG_FORMAT", "json"),
	}
	if e.DatabaseURL == "" && e.SettingsFile == "" {
		return nil, fmt.Errorf("DATABASE_URL (the Django database holding django_gobeat_settings) or MQTTBRIDGE_SETTINGS_FILE is required")
	}
	if e.Task == "" {
		return nil, fmt.Errorf("MQTTBRIDGE_TASK is required: the Celery task called with topic= and payload= for every message")
	}
	for _, d := range []struct {
		key, def string
		dst      *time.Duration
	}{
		{"MQTTBRIDGE_SETTINGS_REFRESH", "60s", &e.SettingsRefresh},
		{"MQTTBRIDGE_PUBLISH_TIMEOUT", "10s", &e.PublishTimeout},
		{"MQTT_KEEPALIVE", "60s", &e.MQTT.KeepAlive},
		{"MQTT_CONNECT_TIMEOUT", "10s", &e.MQTT.ConnectTimeout},
	} {
		v, err := time.ParseDuration(getenv(lookup, d.key, d.def))
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("%s: invalid duration %q", d.key, getenv(lookup, d.key, d.def))
		}
		*d.dst = v
	}

	raw := getenv(lookup, "MQTT_URL", "")
	if raw == "" {
		return nil, fmt.Errorf("MQTT_URL is required (mqtt://host:1883 or mqtts://host:8883)")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("MQTT_URL: %w", err)
	}
	port := u.Port()
	switch u.Scheme {
	case "mqtt", "tcp":
		if port == "" {
			port = "1883"
		}
	case "mqtts", "ssl", "tls":
		if port == "" {
			port = "8883"
		}
		insecure, err := parseBool(getenv(lookup, "MQTT_TLS_INSECURE", ""))
		if err != nil {
			return nil, fmt.Errorf("MQTT_TLS_INSECURE: %w", err)
		}
		e.MQTT.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: insecure} //nolint:gosec // opt-in
	default:
		return nil, fmt.Errorf("MQTT_URL scheme %q is not supported (mqtt, tcp, mqtts, ssl, tls)", u.Scheme)
	}
	if u.Hostname() == "" {
		return nil, fmt.Errorf("MQTT_URL has no host")
	}
	e.MQTT.Addr = net.JoinHostPort(u.Hostname(), port)
	if v, ok := lookup("MQTT_USERNAME"); ok {
		e.MQTT.Username = &v
	} else if u.User != nil {
		name := u.User.Username()
		e.MQTT.Username = &name
	}
	if v, ok := lookup("MQTT_PASSWORD"); ok {
		e.MQTT.Password = &v
	} else if u.User != nil {
		if p, ok := u.User.Password(); ok {
			e.MQTT.Password = &p
		}
	}
	e.MQTT.ClientID = getenv(lookup, "MQTT_CLIENT_ID", "")
	clean, err := parseBool(getenv(lookup, "MQTT_CLEAN_SESSION", "false"))
	if err != nil {
		return nil, fmt.Errorf("MQTT_CLEAN_SESSION: %w", err)
	}
	e.MQTT.CleanSession = clean
	if e.MQTT.ClientID == "" && !clean {
		return nil, fmt.Errorf("MQTT_CLIENT_ID is required with a persistent session (MQTT_CLEAN_SESSION=false, the default)")
	}
	qos, err := strconv.Atoi(getenv(lookup, "MQTT_QOS", "1"))
	if err != nil || qos < 0 || qos > 1 {
		return nil, fmt.Errorf("MQTT_QOS must be 0 or 1")
	}
	topics := getenv(lookup, "MQTT_TOPICS", "")
	if topics == "" {
		return nil, fmt.Errorf("MQTT_TOPICS is required: comma-separated topic filters, e.g. backend/#")
	}
	for _, t := range strings.Split(topics, ",") {
		if t = strings.TrimSpace(t); t != "" {
			e.MQTT.Subscriptions = append(e.MQTT.Subscriptions, mqtt.Subscription{Topic: t, QoS: byte(qos)})
		}
	}
	maxPayload, err := strconv.Atoi(getenv(lookup, "MQTT_MAX_PAYLOAD", strconv.Itoa(8<<20)))
	if err != nil || maxPayload <= 0 {
		return nil, fmt.Errorf("MQTT_MAX_PAYLOAD must be a positive number of bytes")
	}
	e.MQTT.MaxPayload = maxPayload
	return e, nil
}

// override applies the environment overrides to a settings document.
func (e *env) override(s *config.Settings) error {
	if e.BrokerURL != "" {
		v := e.BrokerURL
		s.BrokerURL = &v
	}
	if e.BrokerTransportOptions != "" {
		var to map[string]any
		if err := json.Unmarshal([]byte(e.BrokerTransportOptions), &to); err != nil {
			return fmt.Errorf("MQTTBRIDGE_BROKER_TRANSPORT_OPTIONS: %w", err)
		}
		s.BrokerTransportOptions = to
	}
	if e.Timezone != "" {
		v := e.Timezone
		s.Timezone = &v
	}
	return nil
}
