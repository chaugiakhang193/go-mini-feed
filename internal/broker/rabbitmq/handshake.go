package rabbitmq

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// maxHandshakeFrame is the size of the largest frame a handshake may contain.
// AMQP 0-9-1 sets it for the frames before connection.tune (frame-min-size).
// connection.close and connection.open-ok are shorter.
const maxHandshakeFrame = 4096

// A frame has a type, a channel and the size of its payload, then the payload
// and one end octet. The payload of a method frame starts with the ids of the
// class and the method.
const (
	frameHeadSize   = 7
	frameMethodType = 1
	frameEndOctet   = 0xCE

	classConnection = 10
	methodOpenOk    = 41
	methodClose     = 50
)

// handshake is a TCP connection that keeps the connection.close the broker
// sends before the AMQP connection is open.
//
// amqp091-go v1.15.0 returns ErrCredentials for every handshake that ends
// after connection.start-ok, and ErrVhost for every one that ends after
// connection.open. Both carry the code 403, for a wrong password as well as
// for a network that broke. The frame of the broker tells them apart.
//
// The scan ends with connection.open-ok. From then on Read passes the bytes
// through.
//
// The scan reads plain AMQP, which is what buildURL asks for. With an amqps
// URL the library would run TLS on top of this connection, and the scan would
// find no close in the TLS records.
type handshake struct {
	net.Conn

	// frame is the part of the current frame that has arrived. The library
	// calls Read from one goroutine, and only Read uses frame and over.
	frame []byte
	over  bool

	mu      sync.Mutex
	closed  *amqp.Error // the connection.close of the broker
	readErr error       // the error that ended the handshake
}

// dial returns netDial with h around the connection it opens.
func (h *handshake) dial(netDial func(network, addr string) (net.Conn, error)) func(network, addr string) (net.Conn, error) {
	return func(network, addr string) (net.Conn, error) {
		conn, err := netDial(network, addr)
		if err != nil {
			return nil, err
		}
		h.Conn = conn
		return h, nil
	}
}

// Read reads from the TCP connection. The library gets the bytes after the
// scan, and closed is set before the library returns an error for them.
func (h *handshake) Read(p []byte) (int, error) {
	n, err := h.Conn.Read(p)
	if h.over {
		return n, err
	}
	h.scan(p[:n])
	if err != nil {
		h.mu.Lock()
		h.readErr = err
		h.mu.Unlock()
	}
	return n, err
}

// scan cuts p into frames. It copies no more than the rest of the current
// frame and stops at one that announces more than maxHandshakeFrame.
func (h *handshake) scan(p []byte) {
	for len(p) > 0 && !h.over {
		need := frameHeadSize
		if len(h.frame) >= frameHeadSize {
			need += int(binary.BigEndian.Uint32(h.frame[3:])) + 1
		}
		n := min(need-len(h.frame), len(p))
		h.frame = append(h.frame, p[:n]...)
		p = p[n:]
		if len(h.frame) < need {
			return
		}
		if need == frameHeadSize {
			h.over = binary.BigEndian.Uint32(h.frame[3:]) > maxHandshakeFrame-frameHeadSize-1
			continue
		}
		h.over = h.last(h.frame)
		h.frame = h.frame[:0]
	}
	if h.over {
		h.frame = nil
	}
}

// last reports whether the handshake ends with the frame f. It keeps the
// reason of a connection.close.
func (h *handshake) last(f []byte) bool {
	if f[len(f)-1] != frameEndOctet {
		return true
	}
	payload := f[frameHeadSize : len(f)-1]
	channel := binary.BigEndian.Uint16(f[1:])
	if f[0] != frameMethodType || channel != 0 || len(payload) < 4 || binary.BigEndian.Uint16(payload) != classConnection {
		return false
	}
	switch binary.BigEndian.Uint16(payload[2:]) {
	case methodOpenOk:
		return true
	case methodClose:
		h.mu.Lock()
		h.closed = parseClose(payload[4:])
		h.mu.Unlock()
		return true
	default:
		return false
	}
}

// parseClose returns the code and the text of the arguments of a
// connection.close. It returns nil when they are incomplete.
func parseClose(args []byte) *amqp.Error {
	if len(args) < 3 || len(args) < 3+int(args[2]) {
		return nil
	}
	return &amqp.Error{
		Code:   int(binary.BigEndian.Uint16(args)),
		Reason: string(args[3 : 3+int(args[2])]),
		Server: true,
	}
}

// explain returns the reason of a handshake that failed with err. The
// connection.close of the broker comes first. Without one, ErrCredentials and
// ErrVhost only say which frame did not arrive, and explain names that frame
// and the error of the socket. net.ErrClosed is left out. It comes from the
// client closing a handshake that has already failed.
func (h *handshake) explain(err error) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	var missing string
	switch {
	case h.closed != nil:
		return h.closed
	case errors.Is(err, amqp.ErrCredentials):
		missing = "connection.tune"
	case errors.Is(err, amqp.ErrVhost):
		missing = "connection.open-ok"
	default:
		return err
	}
	if h.readErr == nil || errors.Is(h.readErr, net.ErrClosed) {
		return fmt.Errorf("the broker sent no %s", missing)
	}
	return fmt.Errorf("the broker sent no %s: %w", missing, h.readErr)
}

// plainAuth is amqp.PlainAuth for a client that declares the capability
// authentication_failure_close. RabbitMQ answers a wrong password with
// connection.close only when the client declares it. Other clients get their
// socket closed and no reason.
//
// The library offers no setting for the capability. amqp091-go v1.15.0 writes
// its own capabilities into props, calls Response and encodes props after
// that.
type plainAuth struct {
	amqp.PlainAuth
	props amqp.Table
}

// Response returns the login and declares the capability.
func (a *plainAuth) Response() string {
	if capabilities, ok := a.props["capabilities"].(amqp.Table); ok {
		capabilities["authentication_failure_close"] = true
	}
	return a.PlainAuth.Response()
}
