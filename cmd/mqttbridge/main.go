// Command mqttbridge subscribes to MQTT topics and turns every message into a
// Celery task call, without a Python process.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // the image (FROM scratch) has no system zoneinfo; settings carry e.g. Europe/Bucharest

	"github.com/bapp-open/mqtt-celery-bridge/internal/bridge"
	"github.com/bapp-open/mqtt-celery-bridge/internal/settings"
)

var version = "dev"

func main() {
	cmd := "run"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	switch cmd {
	case "run":
		os.Exit(run())
	case "healthcheck":
		os.Exit(healthcheck())
	case "version":
		fmt.Println(version)
	default:
		fmt.Fprintf(os.Stderr, "usage: mqttbridge [run|healthcheck|version]\n")
		os.Exit(2)
	}
}

func newLogger(level, format string) *slog.Logger {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		lv = slog.LevelInfo
	}
	o := &slog.HandlerOptions{Level: lv}
	if strings.EqualFold(format, "text") {
		return slog.New(slog.NewTextHandler(os.Stderr, o))
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, o))
}

func run() int {
	e, err := loadEnv(os.LookupEnv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mqttbridge:", err)
		return 2
	}
	log := newLogger(e.LogLevel, e.LogFormat)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var src settings.Source = &settings.Postgres{URL: e.DatabaseURL, Key: e.SettingsKey, ConnectTimeout: 10 * time.Second}
	if e.SettingsFile != "" {
		src = settings.File{Path: e.SettingsFile}
	}
	hostname, _ := os.Hostname()
	met := &bridge.Metrics{}
	lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	b, err := bridge.New(lctx, bridge.Config{
		Task:           e.Task,
		Origin:         fmt.Sprintf("gen%d@%s", os.Getpid(), hostname),
		ReplyTo:        bridge.NewReplyTo(),
		Source:         src,
		Override:       e.override,
		PublishTimeout: e.PublishTimeout,
		RefreshEvery:   e.SettingsRefresh,
		Log:            log,
		Metrics:        met,
	})
	cancel()
	if err != nil {
		log.Error("startup failed", "err", err)
		_ = src.Close()
		return 1
	}
	defer b.Close()

	srv := &http.Server{Addr: e.HTTPAddr, Handler: handler(met), ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", e.HTTPAddr)
	if err != nil {
		log.Error("http listen failed", "addr", e.HTTPAddr, "err", err)
		return 1
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server stopped", "err", err)
		}
	}()
	log.Info("mqttbridge starting", "version", version, "task", e.Task, "mqtt", e.MQTT.Addr, "topics", len(e.MQTT.Subscriptions), "http", e.HTTPAddr)

	b.Run(ctx, e.MQTT)

	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	_ = srv.Shutdown(sctx)
	log.Info("mqttbridge stopped")
	return 0
}

func handler(met *bridge.Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		ok, why := met.Healthy()
		if !ok {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		fmt.Fprintln(w, why)
	})
	// /livez only says the process serves HTTP: a broker outage must not
	// get the pod restarted (it would lose nothing, and fix nothing).
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		met.Write(w)
	})
	return mux
}

// healthcheck queries /healthz of the running process (the image has no
// shell or curl).
func healthcheck() int {
	addr := os.Getenv("MQTTBRIDGE_HTTP_ADDR")
	if addr == "" {
		addr = ":9099"
	}
	if strings.HasPrefix(addr, ":") {
		addr = "127.0.0.1" + addr
	}
	c := &http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://" + addr + "/healthz")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, resp.Status)
		return 1
	}
	return 0
}
