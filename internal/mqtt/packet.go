// Package mqtt is a small MQTT 3.1.1 subscriber: CONNECT, SUBSCRIBE, receive
// PUBLISH at QoS 0 or 1, PUBACK on request, keepalive. It publishes nothing
// and never asks for QoS 2, which is all the bridge needs.
package mqtt

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

// Control packet types (MQTT 3.1.1, section 2.2.1).
const (
	typeConnect    = 1
	typeConnack    = 2
	typePublish    = 3
	typePuback     = 4
	typePubrec     = 5
	typePubrel     = 6
	typePubcomp    = 7
	typeSubscribe  = 8
	typeSuback     = 9
	typeUnsuback   = 11
	typePingreq    = 12
	typePingresp   = 13
	typeDisconnect = 14
)

// maxRemaining is the largest remaining length the protocol can encode.
const maxRemaining = 268435455

// ErrProtocol reports a packet this client cannot accept.
var ErrProtocol = errors.New("mqtt protocol error")

func protoErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, a...))
}

// appendRemaining appends the variable-length remaining-length field.
func appendRemaining(b []byte, n int) []byte {
	for {
		d := byte(n % 128)
		n /= 128
		if n > 0 {
			d |= 0x80
		}
		b = append(b, d)
		if n == 0 {
			return b
		}
	}
}

func appendString(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

// packet assembles a control packet from its first byte and body.
func packet(first byte, body []byte) []byte {
	b := make([]byte, 0, 5+len(body))
	b = append(b, first)
	b = appendRemaining(b, len(body))
	return append(b, body...)
}

type connectOpts struct {
	clientID     string
	username     *string
	password     *string
	cleanSession bool
	keepAlive    uint16 // seconds
}

func encodeConnect(o connectOpts) []byte {
	body := appendString(nil, "MQTT")
	body = append(body, 4) // protocol level 3.1.1
	var flags byte
	if o.username != nil {
		flags |= 0x80
	}
	if o.password != nil {
		flags |= 0x40
	}
	if o.cleanSession {
		flags |= 0x02
	}
	body = append(body, flags)
	body = binary.BigEndian.AppendUint16(body, o.keepAlive)
	body = appendString(body, o.clientID)
	if o.username != nil {
		body = appendString(body, *o.username)
	}
	if o.password != nil {
		body = appendString(body, *o.password)
	}
	return packet(typeConnect<<4, body)
}

func encodeSubscribe(id uint16, subs []Subscription) []byte {
	body := binary.BigEndian.AppendUint16(nil, id)
	for _, s := range subs {
		body = appendString(body, s.Topic)
		body = append(body, s.QoS)
	}
	return packet(typeSubscribe<<4|0x02, body)
}

func encodePuback(id uint16) []byte {
	return packet(typePuback<<4, binary.BigEndian.AppendUint16(nil, id))
}

var (
	pingreq    = []byte{typePingreq << 4, 0}
	disconnect = []byte{typeDisconnect << 4, 0}
)

// header is a fixed header that has been read.
type header struct {
	typ       byte
	flags     byte
	remaining int
}

func readHeader(r *bufio.Reader) (header, error) {
	first, err := r.ReadByte()
	if err != nil {
		return header{}, err
	}
	h := header{typ: first >> 4, flags: first & 0x0f}
	mult := 1
	for i := 0; ; i++ {
		if i == 4 {
			return header{}, protoErr("remaining length longer than 4 bytes")
		}
		d, err := r.ReadByte()
		if err != nil {
			return header{}, unexpected(err)
		}
		h.remaining += int(d&0x7f) * mult
		if d&0x80 == 0 {
			break
		}
		mult *= 128
	}
	return h, nil
}

// unexpected turns an EOF in the middle of a packet into ErrUnexpectedEOF.
func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Message is one PUBLISH received from the server.
type Message struct {
	Topic    string
	Payload  []byte
	QoS      byte
	Retain   bool
	Dup      bool
	PacketID uint16 // 0 for QoS 0
	// Truncated is set when the payload exceeded the client's limit and was
	// discarded; Payload is then nil.
	Truncated bool
	// Size is the payload length announced by the server.
	Size int
}

// readPublish reads the body of a PUBLISH whose fixed header is h. A payload
// above maxPayload is discarded (the message is still returned, marked
// Truncated, so that it can be acknowledged).
func readPublish(r *bufio.Reader, h header, maxPayload int) (*Message, error) {
	m := &Message{QoS: (h.flags >> 1) & 0x03, Retain: h.flags&0x01 != 0, Dup: h.flags&0x08 != 0}
	if m.QoS == 3 {
		return nil, protoErr("PUBLISH with QoS 3")
	}
	if m.QoS == 2 {
		return nil, protoErr("PUBLISH with QoS 2; this client subscribes with QoS 0 or 1 only")
	}
	left := h.remaining
	if left < 2 {
		return nil, protoErr("PUBLISH shorter than its topic length")
	}
	var two [2]byte
	if _, err := io.ReadFull(r, two[:]); err != nil {
		return nil, unexpected(err)
	}
	left -= 2
	n := int(binary.BigEndian.Uint16(two[:]))
	if n > left {
		return nil, protoErr("PUBLISH topic length %d beyond the packet", n)
	}
	topic := make([]byte, n)
	if _, err := io.ReadFull(r, topic); err != nil {
		return nil, unexpected(err)
	}
	left -= n
	if !utf8.Valid(topic) {
		return nil, protoErr("PUBLISH topic is not valid UTF-8")
	}
	m.Topic = string(topic)
	if m.QoS > 0 {
		if left < 2 {
			return nil, protoErr("PUBLISH QoS %d without a packet identifier", m.QoS)
		}
		if _, err := io.ReadFull(r, two[:]); err != nil {
			return nil, unexpected(err)
		}
		left -= 2
		m.PacketID = binary.BigEndian.Uint16(two[:])
		if m.PacketID == 0 {
			return nil, protoErr("PUBLISH QoS %d with packet identifier 0", m.QoS)
		}
	}
	m.Size = left
	if left > maxPayload {
		if _, err := io.CopyN(io.Discard, r, int64(left)); err != nil {
			return nil, unexpected(err)
		}
		m.Truncated = true
		return m, nil
	}
	m.Payload = make([]byte, left)
	if _, err := io.ReadFull(r, m.Payload); err != nil {
		return nil, unexpected(err)
	}
	return m, nil
}

// readBody reads a small fixed-size body (CONNACK, SUBACK, ...), refusing
// anything above limit bytes.
func readBody(r *bufio.Reader, h header, limit int) ([]byte, error) {
	if h.remaining > limit {
		return nil, protoErr("packet type %d with %d bytes (limit %d)", h.typ, h.remaining, limit)
	}
	b := make([]byte, h.remaining)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, unexpected(err)
	}
	return b, nil
}

// ConnackError is a CONNACK with a non-zero return code.
type ConnackError struct{ Code byte }

func (e *ConnackError) Error() string {
	reasons := map[byte]string{
		1: "unacceptable protocol version",
		2: "identifier rejected",
		3: "server unavailable",
		4: "bad user name or password",
		5: "not authorized",
	}
	if r, ok := reasons[e.Code]; ok {
		return "mqtt connection refused: " + r
	}
	return fmt.Sprintf("mqtt connection refused: return code %d", e.Code)
}
