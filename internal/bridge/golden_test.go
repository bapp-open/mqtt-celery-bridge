package bridge

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	_ "time/tzdata"

	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/config"
	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/message"
)

// testdata/golden.jsonl.gz comes from tests/differential/gen_golden.py: real
// Celery's task.delay(topic=..., payload=...) captured from a real Redis.
type goldenHeader struct {
	Profile  string
	Settings json.RawMessage
	Origin   string
	ReplyTo  string `json:"reply_to"`
	Task     string
}

type goldenCase struct {
	Profile     string
	Now         string
	TaskID      string `json:"task_id"`
	DeliveryTag string `json:"delivery_tag"`
	Topic       string
	Payload     string
	Pushed      []struct{ Key, Payload string }
}

func splitRedisBody(t *testing.T, payload string) (body []byte, rest string) {
	t.Helper()
	const pre = `{"body": "`
	if !strings.HasPrefix(payload, pre) {
		t.Fatalf("unexpected payload prefix: %.40s", payload)
	}
	end := strings.IndexByte(payload[len(pre):], '"')
	b, err := base64.StdEncoding.DecodeString(payload[len(pre) : len(pre)+end])
	if err != nil {
		t.Fatal(err)
	}
	return b, payload[len(pre)+end:]
}

func unzlib(t *testing.T, b []byte) []byte {
	t.Helper()
	r, err := zlib.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestGoldenDelay(t *testing.T) {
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

	var (
		b       *Bridge
		builder *message.Builder
		ropts   message.RedisOptions
		n       = map[string]int{}
		fails   int
	)
	for sc.Scan() {
		line := sc.Bytes()
		if bytes.Contains(line[:min(len(line), 200)], []byte(`"origin"`)) && bytes.Contains(line, []byte(`"settings"`)) {
			var h goldenHeader
			if err := json.Unmarshal(line, &h); err != nil {
				t.Fatal(err)
			}
			s, err := config.ParseSettings(h.Settings)
			if err != nil {
				t.Fatalf("%s: %v", h.Profile, err)
			}
			if builder, err = message.NewBuilder(s, h.Origin, h.ReplyTo); err != nil {
				t.Fatalf("%s: %v", h.Profile, err)
			}
			if ropts, err = message.RedisOptionsFrom(s.BrokerTransportOptions); err != nil {
				t.Fatalf("%s: %v", h.Profile, err)
			}
			b = &Bridge{cfg: Config{Task: h.Task}}
			continue
		}
		var c goldenCase
		if err := json.Unmarshal(line, &c); err != nil {
			t.Fatal(err)
		}
		now, err := time.Parse("2006-01-02T15:04:05.999999Z", c.Now)
		if err != nil {
			t.Fatal(err)
		}
		fail := func(format string, a ...any) {
			fails++
			if fails <= 10 {
				t.Errorf("%s %s: "+format, append([]any{c.Profile, c.TaskID}, a...)...)
			}
		}
		m, err := b.build(builder, c.Topic, c.Payload, c.TaskID, now)
		if err != nil {
			fail("build: %v", err)
			continue
		}
		if len(c.Pushed) != 1 {
			fail("python pushed %d messages", len(c.Pushed))
			continue
		}
		queue := m.RoutingKey
		if m.Queue != nil {
			queue = m.Queue.Name
		}
		if key := m.RedisQueueKey(queue, ropts); key != c.Pushed[0].Key {
			fail("redis key %q, python %q", key, c.Pushed[0].Key)
		}
		got, want := string(m.RedisPayload(c.DeliveryTag)), c.Pushed[0].Payload
		if _, compressed := m.Headers.Get("compression"); compressed {
			gb, grest := splitRedisBody(t, got)
			wb, wrest := splitRedisBody(t, want)
			if grest != wrest || !bytes.Equal(unzlib(t, gb), unzlib(t, wb)) {
				fail("compressed payload differs\n got  %s\n want %s", grest, wrest)
			}
		} else if got != want {
			fail("payload differs\n got  %s\n want %s", got, want)
		}
		n[c.Profile]++
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if fails > 0 {
		t.Fatalf("%d cases differ", fails)
	}
	for _, p := range []string{"defaults", "routed", "strict", "gzip", "sentinel_like"} {
		if n[p] == 0 {
			t.Errorf("profile %s has no cases", p)
		}
	}
	t.Logf("cases per profile: %v", n)
}
