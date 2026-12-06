package rtmp

import (
	"io"
	"net/url"

	"github.com/nareix/joy5/format/flv/flvio"
)

type ReadWriteFlusher interface {
	io.ReadWriter
	Flush() error
}

type Conn struct {
	LogStageEvent       func(event string, url string)
	LogChunkDataEvent   func(isRead bool, b []byte)
	LogChunkHeaderEvent func(isRead bool, m message)
	LogTagEvent         func(isRead bool, t flvio.Tag)
	LogMsgEvent         func(isRead bool, m message)

	HandleEvent func(msgtypeid uint8, msgdata []byte) (handled bool, err error)

	URL      *url.URL
	PageUrl  string
	TcUrl    string
	FlashVer string

	PubPlayErr            error
	PubPlayOnStatusParams flvio.AMFMap

	closeNotify chan bool

	wrapRW *wrapReadWriter

	peekread chan *message

	avmsgsid            uint32
	writebuf, writebuf2 []byte
	readbuf, readbuf2   []byte
	lastackn, ackn      uint32
	writeMaxChunkSize   int
	ReadMaxChunkSize    int
	readAckSize         uint32
	readcsmap           map[uint32]*message
	aggmsg              *message
	readtime64          int64 // latest unwrapped media time read
	hasreadtime64       bool

	// MaxMessageSize caps the length a chunk header may declare for one
	// message. 0 means DefaultMaxMessageSize.
	MaxMessageSize int
	// MaxPreAuthMessageSize caps every message a server-side connection
	// reads before the peer's publish or play command (the commands before
	// it are small). 0 means DefaultMaxPreAuthMessageSize.
	MaxPreAuthMessageSize int
	// MaxChunkStreams caps the chunk stream IDs one connection may use.
	// 0 means DefaultMaxChunkStreams.
	MaxChunkStreams int

	lastcmd *command

	isserver   bool
	Publishing bool
	Stage      Stage

	SendSampleAccess bool
	BypassMsgtypeid  []uint8
}

// Read limits; exceeding one fails the read, which ends the connection.
// Memory for a message is committed as its data arrives, not when its
// header declares a length.
const (
	DefaultMaxMessageSize        = 4 * 1024 * 1024
	DefaultMaxPreAuthMessageSize = 64 * 1024
	DefaultMaxChunkStreams       = 16
)

func NewConn(rw ReadWriteFlusher) *Conn {
	c := &Conn{}
	c.closeNotify = make(chan bool, 1)
	c.wrapRW = newWrapReadWriter(c, rw)
	c.readcsmap = make(map[uint32]*message)
	c.ReadMaxChunkSize = 128
	c.writeMaxChunkSize = 128
	c.writebuf = make([]byte, 256)
	c.writebuf2 = make([]byte, 256)
	c.readbuf = make([]byte, 256)
	c.readbuf2 = make([]byte, 256)
	c.readAckSize = 2500000
	c.MaxMessageSize = DefaultMaxMessageSize
	c.MaxPreAuthMessageSize = DefaultMaxPreAuthMessageSize
	c.MaxChunkStreams = DefaultMaxChunkStreams
	return c
}

// msgSizeLimit is the largest message the connection reads now.
func (c *Conn) msgSizeLimit() int {
	limit := c.MaxMessageSize
	if limit <= 0 {
		limit = DefaultMaxMessageSize
	}
	if c.isserver && c.Stage < StageGotPublishOrPlayCommand {
		pre := c.MaxPreAuthMessageSize
		if pre <= 0 {
			pre = DefaultMaxPreAuthMessageSize
		}
		if pre < limit {
			limit = pre
		}
	}
	return limit
}

func (c *Conn) maxChunkStreams() int {
	if c.MaxChunkStreams <= 0 {
		return DefaultMaxChunkStreams
	}
	return c.MaxChunkStreams
}

func (c *Conn) writing() bool {
	if c.isserver {
		return !c.Publishing
	} else {
		return c.Publishing
	}
}

func (c *Conn) writePubPlayErrBeforeClose() {
	if c.PubPlayErr == nil {
		return
	}
	if c.Stage < StageGotPublishOrPlayCommand {
		return
	}
	c.Prepare(StageCommandDone, PrepareWriting)
}

func (c *Conn) flushWrite() error {
	return c.wrapRW.Flush()
}

func (c *Conn) CloseNotify() <-chan bool {
	return c.closeNotify
}
