package rtmp

import (
	"bufio"
	"net"
	"time"
)

const (
	EventConnConnected     = 1
	EventHandshakeFailed   = 2
	EventConnDisconnected  = 4
	EventConnConnectFailed = 5
)

var EventString = map[int]string{
	EventConnConnected:     "Connected",
	EventConnConnectFailed: "ConnectFailed",
	EventHandshakeFailed:   "HandshakeFailed",
	EventConnDisconnected:  "ConnDisconnected",
}

type Server struct {
	ReplaceRawConn func(nc net.Conn) net.Conn
	OnNewConn      func(c *Conn)
	HandleConn     func(c *Conn, nc net.Conn)

	// HandshakeTimeout bounds the handshake and the commands up to the
	// peer's publish or play, from accept. 0 means DefaultHandshakeTimeout.
	// It starts before OnNewConn and LogEvent run, so time spent in them
	// counts against it.
	HandshakeTimeout time.Duration

	LogEvent func(c *Conn, nc net.Conn, e int)
}

// DefaultHandshakeTimeout is the server's HandshakeTimeout when unset. It
// is the 15 s that HandleNetConn always allowed before HandshakeTimeout was
// honoured, so servers that do not set it keep the same deadline.
const DefaultHandshakeTimeout = 15 * time.Second

// handshakeTimeout is HandshakeTimeout, or the default when it is unset.
func (s *Server) handshakeTimeout() time.Duration {
	if s.HandshakeTimeout <= 0 {
		return DefaultHandshakeTimeout
	}
	return s.HandshakeTimeout
}

func NewServer() *Server {
	return &Server{
		HandshakeTimeout: DefaultHandshakeTimeout,
	}
}

type bufReadWriter struct {
	*bufio.Reader
	*bufio.Writer
}

var BufioSize = 4096

func (s *Server) HandleNetConn(nc net.Conn) {
	if fn := s.ReplaceRawConn; fn != nil {
		nc = fn(nc)
	}
	nc.SetDeadline(time.Now().Add(s.handshakeTimeout()))

	rw := &bufReadWriter{
		Reader: bufio.NewReaderSize(nc, BufioSize),
		Writer: bufio.NewWriterSize(nc, BufioSize),
	}
	c := NewConn(rw)
	c.isserver = true

	if fn := s.OnNewConn; fn != nil {
		fn(c)
	}

	if fn := s.LogEvent; fn != nil {
		fn(c, nc, EventConnConnected)
	}

	if err := c.Prepare(StageGotPublishOrPlayCommand, 0); err != nil {
		if fn := s.LogEvent; fn != nil {
			fn(c, nc, EventHandshakeFailed)
		}
		nc.Close()
		return
	}
	nc.SetDeadline(time.Time{})

	s.HandleConn(c, nc)
}
