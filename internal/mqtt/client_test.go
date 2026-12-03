package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func strp(s string) *string { return &s }

// fakeServer accepts one connection and runs script on it.
func fakeServer(t *testing.T, script func(t *testing.T, c net.Conn, r *bufio.Reader)) (addr string, wait func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		ln.Close()
		if err != nil {
			return
		}
		defer c.Close()
		script(t, c, bufio.NewReader(c))
	}()
	return ln.Addr().String(), func() { <-done }
}

func readPacket(t *testing.T, r *bufio.Reader) (header, []byte) {
	t.Helper()
	h, err := readHeader(r)
	if err != nil {
		t.Errorf("server read header: %v", err)
		return header{}, nil
	}
	b := make([]byte, h.remaining)
	if _, err := io.ReadFull(r, b); err != nil {
		t.Errorf("server read body: %v", err)
	}
	return h, b
}

func connack(sessionPresent bool, code byte) []byte {
	var f byte
	if sessionPresent {
		f = 1
	}
	return packet(typeConnack<<4, []byte{f, code})
}

func suback(id uint16, codes ...byte) []byte {
	return packet(typeSuback<<4, append(binary.BigEndian.AppendUint16(nil, id), codes...))
}

func publish(topic string, qos byte, id uint16, payload []byte) []byte {
	body := appendString(nil, topic)
	if qos > 0 {
		body = binary.BigEndian.AppendUint16(body, id)
	}
	body = append(body, payload...)
	return packet(typePublish<<4|qos<<1, body)
}

func opts(addr string) Options {
	return Options{
		Addr: addr, ClientID: "bridge-1", Username: strp("user"), Password: strp("secret"),
		KeepAlive: 30 * time.Second, Subscriptions: []Subscription{{Topic: "backend/#", QoS: 1}},
	}
}

func recv(t *testing.T, c *Conn) *Message {
	t.Helper()
	select {
	case m, ok := <-c.Messages():
		if !ok {
			t.Fatalf("connection ended: %v", c.Err())
		}
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
	}
	return nil
}

func TestRemainingLength(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 16383, 16384, 2097151, 2097152, maxRemaining} {
		b := appendRemaining([]byte{0x30}, n)
		h, err := readHeader(bufio.NewReader(bytes.NewReader(b)))
		if err != nil || h.remaining != n || h.typ != typePublish {
			t.Errorf("%d: got %+v, %v", n, h, err)
		}
	}
	if _, err := readHeader(bufio.NewReader(bytes.NewReader([]byte{0x30, 0xff, 0xff, 0xff, 0xff, 0x01}))); !errors.Is(err, ErrProtocol) {
		t.Errorf("5-byte remaining length: %v", err)
	}
}

func TestConnectSubscribeReceiveAck(t *testing.T) {
	acked := make(chan uint16, 1)
	addr, wait := fakeServer(t, func(t *testing.T, c net.Conn, r *bufio.Reader) {
		h, b := readPacket(t, r)
		want := []byte{0, 4, 'M', 'Q', 'T', 'T', 4, 0xC0, 0, 30, 0, 8}
		want = append(want, "bridge-1"...)
		want = append(want, 0, 4, 'u', 's', 'e', 'r', 0, 6, 's', 'e', 'c', 'r', 'e', 't')
		if h.typ != typeConnect || !bytes.Equal(b, want) {
			t.Errorf("CONNECT body % x, want % x", b, want)
		}
		c.Write(connack(true, 0))
		h, b = readPacket(t, r)
		if h.typ != typeSubscribe || h.flags != 2 || !bytes.Equal(b, append(appendString([]byte{0, 1}, "backend/#"), 1)) {
			t.Errorf("SUBSCRIBE %+v % x", h, b)
		}
		// a stored message delivered before the SUBACK (resumed session)
		c.Write(publish("backend/dev1/x", 1, 7, []byte(`{"a":1}`)))
		c.Write(suback(1, 1))
		c.Write(publish("backend/dev2", 0, 0, []byte("hi")))
		h, b = readPacket(t, r)
		if h.typ != typePuback {
			t.Errorf("expected PUBACK, got %d", h.typ)
			return
		}
		acked <- binary.BigEndian.Uint16(b)
		h, _ = readPacket(t, r)
		if h.typ != typeDisconnect {
			t.Errorf("expected DISCONNECT, got %d", h.typ)
		}
	})
	c, err := Dial(context.Background(), opts(addr))
	if err != nil {
		t.Fatal(err)
	}
	if !c.SessionPresent || !bytes.Equal(c.Granted, []byte{1}) {
		t.Errorf("session present %v granted %v", c.SessionPresent, c.Granted)
	}
	m := recv(t, c)
	if m.Topic != "backend/dev1/x" || m.QoS != 1 || m.PacketID != 7 || string(m.Payload) != `{"a":1}` {
		t.Errorf("first message %+v", m)
	}
	m2 := recv(t, c)
	if m2.Topic != "backend/dev2" || m2.QoS != 0 || string(m2.Payload) != "hi" {
		t.Errorf("second message %+v", m2)
	}
	if err := c.Ack(m2); err != nil { // QoS 0: nothing sent
		t.Fatal(err)
	}
	if err := c.Ack(m); err != nil {
		t.Fatal(err)
	}
	if id := <-acked; id != 7 {
		t.Errorf("PUBACK for %d", id)
	}
	c.Close()
	wait()
	if c.Err() != nil {
		t.Errorf("Err after Close: %v", c.Err())
	}
}

func TestConnackRefused(t *testing.T) {
	addr, wait := fakeServer(t, func(t *testing.T, c net.Conn, r *bufio.Reader) {
		readPacket(t, r)
		c.Write(connack(false, 4))
	})
	_, err := Dial(context.Background(), opts(addr))
	var ce *ConnackError
	if !errors.As(err, &ce) || ce.Code != 4 || !strings.Contains(err.Error(), "bad user name or password") {
		t.Fatalf("got %v", err)
	}
	wait()
}

func TestSubscriptionRefused(t *testing.T) {
	addr, wait := fakeServer(t, func(t *testing.T, c net.Conn, r *bufio.Reader) {
		readPacket(t, r)
		c.Write(connack(false, 0))
		readPacket(t, r)
		c.Write(suback(1, 0x80))
	})
	_, err := Dial(context.Background(), opts(addr))
	if err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("got %v", err)
	}
	wait()
}

func TestOversizedPayloadIsDiscarded(t *testing.T) {
	addr, wait := fakeServer(t, func(t *testing.T, c net.Conn, r *bufio.Reader) {
		readPacket(t, r)
		c.Write(connack(false, 0))
		readPacket(t, r)
		c.Write(suback(1, 1))
		c.Write(publish("backend/big", 1, 3, bytes.Repeat([]byte("x"), 100)))
		c.Write(publish("backend/small", 0, 0, []byte("ok")))
		readPacket(t, r) // DISCONNECT
	})
	o := opts(addr)
	o.MaxPayload = 10
	c, err := Dial(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	m := recv(t, c)
	if !m.Truncated || m.Payload != nil || m.Size != 100 || m.PacketID != 3 {
		t.Errorf("big message %+v", m)
	}
	if m := recv(t, c); string(m.Payload) != "ok" {
		t.Errorf("next message %+v", m)
	}
	c.Close()
	wait()
}

func TestDeadServerIsDetected(t *testing.T) {
	addr, wait := fakeServer(t, func(t *testing.T, c net.Conn, r *bufio.Reader) {
		readPacket(t, r)
		c.Write(connack(false, 0))
		readPacket(t, r)
		c.Write(suback(1, 0))
		// answer nothing more (no PINGRESP) until the client gives up
		io.Copy(io.Discard, r)
	})
	o := opts(addr)
	o.KeepAlive = time.Second
	c, err := Dial(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("dead server not detected")
	}
	if err := c.Err(); err == nil || !strings.Contains(err.Error(), "nothing received") {
		t.Errorf("Err = %v", err)
	}
	c.Close()
	wait()
}

func TestBusyConsumerIsNotADeadServer(t *testing.T) {
	addr, wait := fakeServer(t, func(t *testing.T, c net.Conn, r *bufio.Reader) {
		readPacket(t, r)
		c.Write(connack(false, 0))
		readPacket(t, r)
		c.Write(suback(1, 0))
		for i := 0; i < 70; i++ { // more than the channel holds
			c.Write(publish("backend/x", 0, 0, []byte("m")))
		}
		go io.Copy(io.Discard, r) // PINGREQs; never answered while the reader is blocked anyway
		time.Sleep(4 * time.Second)
	})
	o := opts(addr)
	o.KeepAlive = time.Second
	c, err := Dial(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond) // consumer busy for longer than 1.5 x keepalive
	if err := c.Err(); err != nil {
		t.Fatalf("connection dropped while the consumer was busy: %v", err)
	}
	for i := 0; i < 70; i++ {
		recv(t, c)
	}
	c.Close()
	wait()
}

func TestMalformedPublish(t *testing.T) {
	for name, pkt := range map[string][]byte{
		"qos2":           packet(typePublish<<4|2<<1, append(appendString(nil, "t"), 0, 1)),
		"topic overflow": packet(typePublish<<4, []byte{0, 9, 'a'}),
		"bad utf8":       packet(typePublish<<4, []byte{0, 1, 0xff}),
		"packet id 0":    packet(typePublish<<4|1<<1, append(appendString(nil, "t"), 0, 0)),
	} {
		t.Run(name, func(t *testing.T) {
			r := bufio.NewReader(bytes.NewReader(pkt))
			h, err := readHeader(r)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := readPublish(r, h, 1<<20); !errors.Is(err, ErrProtocol) {
				t.Errorf("got %v", err)
			}
		})
	}
}

func TestDialValidation(t *testing.T) {
	o := opts("127.0.0.1:1")
	o.ClientID = ""
	if _, err := Dial(context.Background(), o); err == nil || !strings.Contains(err.Error(), "client id") {
		t.Errorf("empty client id: %v", err)
	}
	o = opts("127.0.0.1:1")
	o.Subscriptions[0].QoS = 2
	if _, err := Dial(context.Background(), o); err == nil || !strings.Contains(err.Error(), "QoS 2") {
		t.Errorf("qos 2: %v", err)
	}
}
