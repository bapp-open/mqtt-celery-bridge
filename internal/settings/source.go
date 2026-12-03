// Package settings loads the Celery settings document that django_gobeat's
// `manage.py gobeat_sync` writes: broker URL and transport options, queues,
// and every registered task with the routing Celery resolved for it.
package settings

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrNoSettings means the database has no settings row (yet).
var ErrNoSettings = errors.New("no settings row in django_gobeat_settings: install django_gobeat in the Django project and run `manage.py gobeat_sync`")

// Source returns the settings document and a version that changes whenever
// the document does.
type Source interface {
	Load(ctx context.Context) (data []byte, version string, err error)
	Close() error
}

// Postgres reads the row from django_gobeat_settings. It keeps one
// connection and reconnects after an error.
type Postgres struct {
	URL            string
	Key            string // the row's key, "default" unless configured
	ConnectTimeout time.Duration

	mu   sync.Mutex
	conn *pgx.Conn
}

func (p *Postgres) connect(ctx context.Context) (*pgx.Conn, error) {
	if p.conn != nil && !p.conn.IsClosed() {
		return p.conn, nil
	}
	cfg, err := pgx.ParseConfig(p.URL)
	if err != nil {
		return nil, fmt.Errorf("DATABASE_URL: %w", err)
	}
	if cfg.RuntimeParams["application_name"] == "" {
		cfg.RuntimeParams["application_name"] = "mqtt-celery-bridge"
	}
	if p.ConnectTimeout > 0 {
		cfg.ConnectTimeout = p.ConnectTimeout
	}
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	p.conn = c
	return c, nil
}

// Load implements Source.
func (p *Postgres) Load(ctx context.Context) ([]byte, string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.connect(ctx)
	if err != nil {
		return nil, "", err
	}
	key := p.Key
	if key == "" {
		key = "default"
	}
	var version, data string
	err = c.QueryRow(ctx, "SELECT version, data::text FROM django_gobeat_settings WHERE key = $1", key).Scan(&version, &data)
	var pe *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows), errors.As(err, &pe) && pe.Code == "42P01":
		return nil, "", ErrNoSettings
	case err != nil:
		_ = c.Close(context.Background())
		p.conn = nil
		return nil, "", err
	}
	return []byte(data), version, nil
}

// Close implements Source.
func (p *Postgres) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return nil
	}
	err := p.conn.Close(context.Background())
	p.conn = nil
	return err
}

// File reads the document from a JSON file (for example the output of
// `gobeat_sync`'s settings, or a hand-written one in tests). The version is
// the content hash.
type File struct{ Path string }

// Load implements Source.
func (f File) Load(context.Context) ([]byte, string, error) {
	b, err := os.ReadFile(f.Path)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(b)
	return b, hex.EncodeToString(sum[:8]), nil
}

// Close implements Source.
func (File) Close() error { return nil }
