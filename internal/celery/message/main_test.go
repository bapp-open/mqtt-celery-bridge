package message

import (
	"testing"

	"github.com/bapp-open/mqtt-celery-bridge/internal/celery/leakcheck"
)

func TestMain(m *testing.M) { leakcheck.Main(m) }
