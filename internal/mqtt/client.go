package mqtt

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
)

// Subscription is one topic filter and the maximum QoS asked for it.
type Subscription struct {
	Topic string
	QoS   byte // 0 or 1
}

// Options configure one connection.
type Options struct {
	Addr      string      // host:port
	TLSConfig *tls.Config // nil for plain TCP
	ClientID  string
	// Username and Password are sent when non-nil (an empty string is a
	// valid user name).
	Username     *string
	Password     *string
	CleanSession bool
	// KeepAlive is announced to the server; a PINGREQ goes out every half of
	// it and the connection is dropped when nothing arrives for 1.5 times it.
	KeepAlive      time.Duration
	ConnectTimeout time.Duration
	Subscriptions  []Subscription
	// MaxPayload bounds the payload kept in memory; larger messages are
	// discarded and delivered with Truncated set.
	MaxPayload int
}

// Conn is a subscribed session. Messages arrive through Messages; the
// connection's terminal error is available from Err once Done is closed.
type Conn struct {
	conn net.Conn
	opts Options

	// SessionPresent is the CONNACK flag: the server resumed a stored
	// session (only possible with CleanSession false).
	SessionPresent bool
	// Granted holds the QoS the server granted per subscription.
	Granted []byte

	msgs chan *Message
	done chan struct{}

	wmu  sync.Mutex // serialises writes
	once sync.Once
	err  error

	lastRecv atomicTime
	wg       sync.WaitGroup
}

type atomicTime struct {
	mu sync.Mutex
	t  time.Time
}

func (a *atomicTime) set(t time.Time) { a.mu.Lock(); a.t = t; a.mu.Unlock() }
func (a *atomicTime) get() time.Time  { a.mu.Lock(); defer a.mu.Unlock(); return a.t }

// Dial connects, waits for CONNACK, subscribes and waits for SUBACK. The
// returned Conn is already receiving.
func Dial(ctx context.Context, o Options) (*Conn, error) {
	if o.ClientID == "" && !o.CleanSession {
		return nil, errors.New("mqtt: a persistent session (clean session off) needs a client id")
	}
	if len(o.Subscriptions) == 0 {
		return nil, errors.New("mqtt: no subscriptions")
	}
	for _, s := range o.Subscriptions {
		if s.QoS > 1 {
			return nil, fmt.Errorf("mqtt: QoS %d for %q is not supported (0 or 1)", s.QoS, s.Topic)
		}
	}
	if o.KeepAlive <= 0 {
		o.KeepAlive = 60 * time.Second
	}
	if o.KeepAlive > 65535*time.Second {
		return nil, errors.New("mqtt: keepalive above 65535s")
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 10 * time.Second
	}
	if o.MaxPayload <= 0 {
		o.MaxPayload = 8 << 20
	}

	dctx, cancel := context.WithTimeout(ctx, o.ConnectTimeout)
	defer cancel()
	var d net.Dialer
	nc, err := d.DialContext(dctx, "tcp", o.Addr)
	if err != nil {
		return nil, err
	}
	if o.TLSConfig != nil {
		cfg := o.TLSConfig.Clone()
		if cfg.ServerName == "" {
			host, _, _ := net.SplitHostPort(o.Addr)
			cfg.ServerName = host
		}
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(dctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = tc
	}
	c := &Conn{conn: nc, opts: o, msgs: make(chan *Message, 64), done: make(chan struct{})}
	r := bufio.NewReader(nc)
	if err := c.handshake(dctx, r); err != nil {
		nc.Close()
		return nil, err
	}
	c.lastRecv.set(time.Now())
	c.wg.Add(2)
	go c.readLoop(r)
	go c.pingLoop()
	return c, nil
}

func (c *Conn) handshake(ctx context.Context, r *bufio.Reader) error {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(dl)
		defer c.conn.SetDeadline(time.Time{})
	}
	o := c.opts
	if _, err := c.conn.Write(encodeConnect(connectOpts{
		clientID: o.ClientID, username: o.Username, password: o.Password,
		cleanSession: o.CleanSession, keepAlive: uint16(o.KeepAlive / time.Second),
	})); err != nil {
		return err
	}
	h, err := readHeader(r)
	if err != nil {
		return unexpected(err)
	}
	if h.typ != typeConnack {
		return protoErr("expected CONNACK, got packet type %d", h.typ)
	}
	b, err := readBody(r, h, 2)
	if err != nil {
		return err
	}
	if len(b) != 2 {
		return protoErr("CONNACK of %d bytes", len(b))
	}
	if b[1] != 0 {
		return &ConnackError{Code: b[1]}
	}
	c.SessionPresent = b[0]&0x01 != 0

	const subID = 1
	if _, err := c.conn.Write(encodeSubscribe(subID, o.Subscriptions)); err != nil {
		return err
	}
	// With a resumed session the server may deliver stored messages before
	// the SUBACK; keep them in order for the read loop.
	for {
		h, err := readHeader(r)
		if err != nil {
			return unexpected(err)
		}
		switch h.typ {
		case typePublish:
			m, err := readPublish(r, h, o.MaxPayload)
			if err != nil {
				return err
			}
			select {
			case c.msgs <- m:
			default:
				return protoErr("more than %d messages before SUBACK", cap(c.msgs))
			}
		case typeSuback:
			b, err := readBody(r, h, 2+len(o.Subscriptions))
			if err != nil {
				return err
			}
			if len(b) != 2+len(o.Subscriptions) || binary.BigEndian.Uint16(b) != subID {
				return protoErr("SUBACK does not match the SUBSCRIBE")
			}
			c.Granted = b[2:]
			for i, g := range c.Granted {
				if g == 0x80 {
					return fmt.Errorf("mqtt: subscription to %q refused by the server", o.Subscriptions[i].Topic)
				}
				if g > 2 {
					return protoErr("SUBACK return code %#x", g)
				}
			}
			return nil
		default:
			return protoErr("expected SUBACK, got packet type %d", h.typ)
		}
	}
}

// Messages delivers received PUBLISH packets in order. It is closed when the
// connection ends.
func (c *Conn) Messages() <-chan *Message { return c.msgs }

// Done is closed when the connection has ended.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err is the reason the connection ended (nil before Done is closed, and
// after a Close).
func (c *Conn) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

func (c *Conn) fail(err error) {
	c.once.Do(func() {
		c.err = err
		_ = c.conn.Close()
		close(c.done)
	})
}

func (c *Conn) write(b []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(c.opts.KeepAlive))
	_, err := c.conn.Write(b)
	if err != nil {
		c.fail(fmt.Errorf("mqtt write: %w", err))
	}
	return err
}

// Ack acknowledges a QoS 1 message (PUBACK); QoS 0 messages need nothing.
func (c *Conn) Ack(m *Message) error {
	if m.QoS == 0 {
		return nil
	}
	return c.write(encodePuback(m.PacketID))
}

// Close sends DISCONNECT and closes the connection; unacknowledged QoS 1
// messages are redelivered by the server to the next session.
func (c *Conn) Close() error {
	select {
	case <-c.done:
	default:
		c.wmu.Lock()
		_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_, _ = c.conn.Write(disconnect)
		c.wmu.Unlock()
		c.fail(nil)
	}
	c.wg.Wait()
	return nil
}

func (c *Conn) readLoop(r *bufio.Reader) {
	defer c.wg.Done()
	defer close(c.msgs)
	for {
		h, err := readHeader(r)
		if err != nil {
			c.fail(fmt.Errorf("mqtt read: %w", err))
			return
		}
		c.lastRecv.set(time.Now())
		switch h.typ {
		case typePublish:
			m, err := readPublish(r, h, c.opts.MaxPayload)
			if err != nil {
				c.fail(err)
				return
			}
			if !c.deliver(m) {
				return
			}
		case typePingresp, typeUnsuback, typePuback, typePubcomp, typePubrec, typePubrel, typeSuback:
			// Nothing to do: only PINGRESP is expected; the others cannot
			// follow anything this client sends, and are skipped.
			if _, err := readBody(r, h, 1<<16); err != nil {
				c.fail(err)
				return
			}
		default:
			c.fail(protoErr("unexpected packet type %d from the server", h.typ))
			return
		}
	}
}

func (c *Conn) pingLoop() {
	defer c.wg.Done()
	ka := c.opts.KeepAlive
	t := time.NewTicker(ka / 2)
	defer t.Stop()
	for {
		select {
		case <-c.done:
			return
		case now := <-t.C:
			if since := now.Sub(c.lastRecv.get()); since > ka+ka/2 {
				c.fail(fmt.Errorf("mqtt: nothing received from the server for %s (keepalive %s)", since.Round(time.Second), ka))
				return
			}
			if c.write(pingreq) != nil {
				return
			}
		}
	}
}

// deliver hands m to the consumer. While the consumer is busy (a message
// waiting on the Celery broker) the server is not read; that is our own
// back-pressure, not a dead server, so the liveness clock keeps moving.
func (c *Conn) deliver(m *Message) bool {
	select {
	case c.msgs <- m:
		return true
	case <-c.done:
		return false
	default:
	}
	t := time.NewTicker(c.opts.KeepAlive / 4)
	defer t.Stop()
	for {
		select {
		case c.msgs <- m:
			c.lastRecv.set(time.Now())
			return true
		case <-c.done:
			return false
		case now := <-t.C:
			c.lastRecv.set(now)
		}
	}
}
