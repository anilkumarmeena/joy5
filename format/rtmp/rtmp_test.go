package rtmp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nareix/joy5/av"
	"github.com/nareix/joy5/format/flv/flvio"
	"github.com/nareix/joy5/utils/bits/pio"
)

// chunks builds raw RTMP chunk bytes for feeding a Conn.
type chunks struct{ bytes.Buffer }

func (b *chunks) basic(fmt_ uint8, csid uint8) {
	if csid < 2 || csid > 63 {
		panic("test helper supports one-byte basic headers only")
	}
	b.WriteByte(fmt_<<6 | csid)
}

func (b *chunks) u24(v uint32) { b.Write([]byte{byte(v >> 16), byte(v >> 8), byte(v)}) }
func (b *chunks) u32be(v uint32) {
	var x [4]byte
	pio.PutU32BE(x[:], v)
	b.Write(x[:])
}

// ts writes a 24-bit timestamp field and returns whether an extended
// timestamp must follow.
func (b *chunks) ts(v uint32) bool {
	if v >= ffffff {
		b.u24(ffffff)
		return true
	}
	b.u24(v)
	return false
}

// type0 writes a type 0 header; the caller writes the payload.
func (b *chunks) type0(csid uint8, ts uint32, length int, typ uint8, sid uint32) {
	b.basic(0, csid)
	ext := b.ts(ts)
	b.u24(uint32(length))
	b.WriteByte(typ)
	var x [4]byte
	pio.PutU32LE(x[:], sid)
	b.Write(x[:])
	if ext {
		b.u32be(ts)
	}
}

func (b *chunks) type1(csid uint8, delta uint32, length int, typ uint8) {
	b.basic(1, csid)
	ext := b.ts(delta)
	b.u24(uint32(length))
	b.WriteByte(typ)
	if ext {
		b.u32be(delta)
	}
}

func (b *chunks) type2(csid uint8, delta uint32) {
	b.basic(2, csid)
	if b.ts(delta) {
		b.u32be(delta)
	}
}

func (b *chunks) type3(csid uint8) { b.basic(3, csid) }

type memRW struct {
	*bufio.Reader
	*bufio.Writer
}

// memConn returns a Conn reading in; server-side in the given stage.
func memConn(in []byte, server bool, stage Stage) *Conn {
	c := NewConn(&memRW{
		Reader: bufio.NewReader(bytes.NewReader(in)),
		Writer: bufio.NewWriter(io.Discard),
	})
	c.isserver = server
	c.Stage = stage
	return c
}

func payload(n int, seed byte) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = seed + byte(i)
	}
	return p
}

// readAll reads messages until the input is exhausted.
func readAll(t *testing.T, c *Conn) (msgs []*message) {
	t.Helper()
	for {
		m, err := c.readMsg()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		msgs = append(msgs, m)
	}
}

func wantErr(t *testing.T, err error, sub string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), sub) {
		t.Fatalf("err = %v, want one containing %q", err, sub)
	}
}

func TestPreAuthMessageSizeLimit(t *testing.T) {
	var b chunks
	b.type0(3, 0, DefaultMaxPreAuthMessageSize+1, msgtypeidCommandMsgAMF0, 0)
	c := memConn(b.Bytes(), true, StageHandshakeDone)
	_, err := c.readChunk()
	wantErr(t, err, "MsgDataTooBig")

	// The cap applies to every type before publish/play, not just commands.
	b.Reset()
	b.type0(6, 0, DefaultMaxPreAuthMessageSize+1, msgtypeidVideoMsg, 1)
	c = memConn(b.Bytes(), true, StageHandshakeDone)
	_, err = c.readChunk()
	wantErr(t, err, "MsgDataTooBig")

	// At the cap it is fine.
	b.Reset()
	p := payload(DefaultMaxPreAuthMessageSize, 1)
	b.type0(3, 0, len(p), msgtypeidCommandMsgAMF0, 0)
	b.Write(p)
	c = memConn(b.Bytes(), true, StageHandshakeDone)
	c.ReadMaxChunkSize = len(p)
	msgs := readAll(t, c)
	if len(msgs) != 1 || !bytes.Equal(msgs[0].msgdata, p) {
		t.Fatalf("got %d msgs", len(msgs))
	}

	// A custom pre-auth cap is honoured.
	b.Reset()
	b.type0(3, 0, 1025, msgtypeidCommandMsgAMF0, 0)
	c = memConn(b.Bytes(), true, StageHandshakeDone)
	c.MaxPreAuthMessageSize = 1024
	_, err = c.readChunk()
	wantErr(t, err, "MsgDataTooBig(1025>1024)")
}

func TestPreAuthLimitLiftsAfterPublishCommand(t *testing.T) {
	for _, stage := range []Stage{StageGotPublishOrPlayCommand, StageCommandDone, StageDataStart} {
		var b chunks
		b.type0(6, 0, 1<<20, msgtypeidVideoMsg, 1)
		c := memConn(b.Bytes(), true, stage)
		if _, err := c.readChunk(); err != io.EOF {
			t.Fatalf("stage %v: err = %v, want EOF (header accepted, data missing)", stage, err)
		}
	}
}

func TestClientSideHasNoPreAuthLimit(t *testing.T) {
	var b chunks
	p := payload(200*1024, 3)
	b.type0(5, 0, len(p), msgtypeidDataMsgAMF0, 1)
	b.Write(p)
	c := memConn(b.Bytes(), false, StageHandshakeDone)
	c.ReadMaxChunkSize = len(p)
	msgs := readAll(t, c)
	if len(msgs) != 1 || !bytes.Equal(msgs[0].msgdata, p) {
		t.Fatalf("message not read back intact")
	}
}

func TestMaxMessageSize(t *testing.T) {
	var b chunks
	b.type0(6, 0, DefaultMaxMessageSize+1, msgtypeidVideoMsg, 1)
	c := memConn(b.Bytes(), true, StageDataStart)
	_, err := c.readChunk()
	wantErr(t, err, "MsgDataTooBig")

	b.Reset()
	b.type0(6, 0, 5000, msgtypeidVideoMsg, 1)
	c = memConn(b.Bytes(), true, StageDataStart)
	c.MaxMessageSize = 4096
	_, err = c.readChunk()
	wantErr(t, err, "MsgDataTooBig(5000>4096)")

	// The pre-auth cap never raises the overall one.
	b.Reset()
	b.type0(3, 0, 2000, msgtypeidCommandMsgAMF0, 0)
	c = memConn(b.Bytes(), true, StageHandshakeDone)
	c.MaxMessageSize = 1000
	_, err = c.readChunk()
	wantErr(t, err, "MsgDataTooBig(2000>1000)")
}

// A header that declares a large message must not commit memory for it:
// the buffer grows only with the data that actually arrives.
func TestMessageMemoryGrowsWithData(t *testing.T) {
	const declared = 3 << 20
	const chunk = 4096
	full := payload(declared, 7)

	var b chunks
	b.type0(6, 0, declared, msgtypeidVideoMsg, 1)
	b.Write(full[:chunk])
	c := memConn(b.Bytes(), true, StageDataStart)
	c.ReadMaxChunkSize = chunk
	if msg, err := c.readChunk(); err != nil || msg != nil {
		t.Fatalf("readChunk = %v, %v", msg, err)
	}
	cs := c.readcsmap[6]
	if got := cap(cs.msgdata); got > chunk {
		t.Fatalf("after one %d-byte chunk of a %d-byte message, buffer cap = %d, want <= %d",
			chunk, declared, got, chunk)
	}

	// A header alone commits at most msgMinRead: the first read step.
	b.Reset()
	b.type0(6, 0, DefaultMaxMessageSize, msgtypeidVideoMsg, 1)
	c = memConn(b.Bytes(), true, StageDataStart)
	if _, err := c.readChunk(); err != io.EOF && err != io.ErrUnexpectedEOF {
		t.Fatalf("header only: readChunk err = %v", err)
	}
	if got := cap(c.readcsmap[6].msgdata); got > msgMinRead {
		t.Fatalf("header only: buffer cap = %d, want <= %d", got, msgMinRead)
	}

	// Many declared-but-empty messages, one per chunk stream: the total
	// stays small.
	b.Reset()
	for csid := uint8(3); csid < 3+DefaultMaxChunkStreams; csid++ {
		b.type0(csid, 0, DefaultMaxMessageSize, msgtypeidVideoMsg, 1)
		b.WriteByte(0)
	}
	c = memConn(b.Bytes(), true, StageDataStart)
	c.ReadMaxChunkSize = 1
	for {
		if _, err := c.readChunk(); err != nil {
			if err != io.EOF {
				t.Fatal(err)
			}
			break
		}
	}
	total := 0
	for _, cs := range c.readcsmap {
		total += cap(cs.msgdata)
	}
	if limit := DefaultMaxChunkStreams * msgMinRead; total > limit {
		t.Fatalf("total buffered = %d, want <= %d", total, limit)
	}

	// Feeding the full message still reassembles it exactly, and the
	// buffer ends no larger than the message.
	b.Reset()
	b.type0(6, 0, declared, msgtypeidVideoMsg, 1)
	for off := 0; off < declared; off += chunk {
		if off > 0 {
			b.type3(6)
		}
		end := off + chunk
		if end > declared {
			end = declared
		}
		b.Write(full[off:end])
	}
	c = memConn(b.Bytes(), true, StageDataStart)
	c.ReadMaxChunkSize = chunk
	msgs := readAll(t, c)
	if len(msgs) != 1 {
		t.Fatalf("got %d messages", len(msgs))
	}
	if !bytes.Equal(msgs[0].msgdata, full) {
		t.Fatal("reassembled data differs")
	}
	if cap(msgs[0].msgdata) != declared {
		t.Fatalf("cap = %d, want %d", cap(msgs[0].msgdata), declared)
	}
	if c.readcsmap[6].msgdata != nil {
		t.Fatal("chunk stream still holds the delivered message's buffer")
	}
}

// With a chunk size as large as the message (a peer may set up to 2^31-1
// before auth), one chunk is the whole message. Its buffer must still grow
// with the data that arrives, not jump to the declared length when the
// chunk starts.
func TestLargeChunkMemoryGrowsWithData(t *testing.T) {
	const declared = DefaultMaxPreAuthMessageSize
	full := payload(declared, 3)
	for _, tc := range []struct {
		sent    int
		maxCap  int
		wantMsg bool
	}{
		{1, msgMinRead, false},
		{msgMaxRead + 100, 2 * msgMaxRead, false},
		{declared, declared, true},
	} {
		var b chunks
		b.type0(3, 0, declared, msgtypeidCommandMsgAMF0, 0)
		b.Write(full[:tc.sent])
		c := memConn(b.Bytes(), true, StageHandshakeDone)
		c.ReadMaxChunkSize = 0x7fffffff
		msg, err := c.readChunk()
		if tc.wantMsg {
			if err != nil || msg == nil || !bytes.Equal(msg.msgdata, full) {
				t.Fatalf("full message: readChunk = %v, %v", msg != nil, err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("sent %d of %d bytes: readChunk returned no error", tc.sent, declared)
		}
		if got := cap(c.readcsmap[3].msgdata); got > tc.maxCap {
			t.Fatalf("sent %d of %d bytes in one chunk: buffer cap = %d, want <= %d",
				tc.sent, declared, got, tc.maxCap)
		}
	}
}

func TestChunkStreamLimit(t *testing.T) {
	build := func(n int) []byte {
		var b chunks
		for i := 0; i < n; i++ {
			b.type0(uint8(3+i), 0, 1, msgtypeidDataMsgAMF0, 1)
			b.WriteByte(byte(i))
		}
		return b.Bytes()
	}

	c := memConn(build(DefaultMaxChunkStreams), true, StageDataStart)
	if got := len(readAll(t, c)); got != DefaultMaxChunkStreams {
		t.Fatalf("got %d messages", got)
	}

	c = memConn(build(DefaultMaxChunkStreams+1), true, StageDataStart)
	var err error
	for err == nil {
		_, err = c.readMsg()
	}
	wantErr(t, err, "TooManyCsid")
	if len(c.readcsmap) != DefaultMaxChunkStreams {
		t.Fatalf("tracked %d chunk streams, want %d", len(c.readcsmap), DefaultMaxChunkStreams)
	}

	c = memConn(build(5), true, StageDataStart)
	c.MaxChunkStreams = 4
	err = nil
	for err == nil {
		_, err = c.readMsg()
	}
	wantErr(t, err, "TooManyCsid(4)")
}

func TestSetChunkSizeZeroRejected(t *testing.T) {
	var b chunks
	b.type0(2, 0, 4, msgtypeidSetChunkSize, 0)
	b.u32be(0)
	c := memConn(b.Bytes(), true, StageHandshakeDone)
	_, err := c.readMsgHandleEvent()
	wantErr(t, err, "SetChunkSizeInvalid")
}

func TestUnwrapTs(t *testing.T) {
	const w = int64(1) << 32
	for _, tc := range []struct {
		name string
		ref  int64
		ts   uint32
		want int64
	}{
		{"forward", 1000, 1040, 1040},
		{"same", 1000, 1000, 1000},
		{"small step back", 1000, 990, 990},
		{"wrap", w - 10, 30, w + 30},
		{"jitter back across wrap", w + 5, 0xfffffff0, w - 16},
		{"second epoch forward", w + 5, 100, w + 100},
		{"second wrap", 2*w - 1, 3, 2*w + 3},
		{"small step back below zero stays negative", 100, 0xfffffff0, -16},
		{"step back below zero from zero", 0, 0xffffffbe, -66},
		{"step back to the limit below zero", 0, uint32(w - maxTsBelowZero), -maxTsBelowZero},
		{"further below zero is the raw ts", 0, uint32(w - maxTsBelowZero - 1), w - maxTsBelowZero - 1},
		{"large step back below zero is the raw ts", 100, uint32(w - 20*60*1000), w - 20*60*1000},
		{"large forward jump in epoch 0 kept raw", 0, 3_000_000_000, 3_000_000_000},
		{"large step back in epoch 0 is a wrap", 4_000_000_000, 100, w + 100},
	} {
		if got := unwrapTs(tc.ref, tc.ts); got != tc.want {
			t.Errorf("%s: unwrapTs(%d, %#x) = %d, want %d", tc.name, tc.ref, tc.ts, got, tc.want)
		}
	}
}

// readTagTimes reads tags from c until EOF and returns their unwrapped and
// wire times.
func readTagTimes(t *testing.T, c *Conn) (ts []int64, wire []uint32) {
	t.Helper()
	for {
		tag, t64, err := c.ReadTagTs()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatalf("ReadTagTs: %v", err)
		}
		ts = append(ts, t64)
		wire = append(wire, tag.Time)
	}
}

func eq(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestTimestampWrapAllHeaderTypes(t *testing.T) {
	const w = int64(1) << 32
	const dm = msgtypeidDataMsgAMF0
	var b chunks
	// A stream that has been running for days; the first message is far
	// enough from the wrap to be read as its raw timestamp.
	const prime = 0xf0000000
	b.type0(5, prime, 1, dm, 1)
	b.WriteByte(0)
	start := uint32(0xffffff00) // extended timestamp
	b.type0(5, start, 1, dm, 1)
	b.WriteByte(1)
	b.type1(5, 0x80, 1, dm) // 0xffffff80
	b.WriteByte(2)
	b.type2(5, 0x80) // wraps to 0
	b.WriteByte(3)
	b.type3(5) // new message, same delta: 0x80
	b.WriteByte(4)
	b.type1(5, 0x01000000, 1, dm) // extended delta
	b.WriteByte(5)
	b.type0(5, 0x01000100, 1, dm, 1) // absolute, after the wrap
	b.WriteByte(6)
	b.type0(5, 0x01000000, 1, dm, 1) // absolute small step back, not a wrap
	b.WriteByte(7)

	c := memConn(b.Bytes(), true, StageDataStart)
	got, wire := readTagTimes(t, c)
	want := []int64{
		prime,
		int64(start),
		int64(start) + 0x80,
		w,
		w + 0x80,
		w + 0x80 + 0x01000000,
		w + 0x01000100,
		w + 0x01000000,
	}
	if !eq(got, want) {
		t.Fatalf("times = %#x, want %#x", got, want)
	}
	for i := range got {
		if wire[i] != uint32(got[i]) {
			t.Fatalf("tag %d: tag.Time = %#x, want low 32 bits %#x", i, wire[i], uint32(got[i]))
		}
	}
}

// Audio and video on separate chunk streams wrap at slightly different
// moments; each keeps its own time and a chunk stream opened after the wrap
// starts in the current epoch.
func TestTimestampWrapPerChunkStream(t *testing.T) {
	const w = int64(1) << 32
	const dm = msgtypeidDataMsgAMF0
	var b chunks
	write := func(csid uint8, ts uint32) {
		b.type0(csid, ts, 1, dm, 1)
		b.WriteByte(csid)
	}
	write(6, 0xf0000000) // video, days into the stream
	write(6, 0xffffffe0)
	write(4, 0xffffffd8) // audio, first seen just before the wrap
	write(6, 0x00000010) // video wraps
	write(4, 0xfffffff8) // audio not yet
	write(4, 0x00000008) // audio wraps
	write(6, 0x00000030)
	write(7, 0x00000040) // new chunk stream after the wrap

	c := memConn(b.Bytes(), true, StageDataStart)
	got, _ := readTagTimes(t, c)
	want := []int64{0xf0000000, w - 0x20, w - 0x28, w + 0x10, w - 0x08, w + 0x08, w + 0x30, w + 0x40}
	if !eq(got, want) {
		t.Fatalf("times = %#x, want %#x", got, want)
	}
}

func TestTimestampWrapInAggregate(t *testing.T) {
	const w = int64(1) << 32
	// Two FLV data tags whose own times straddle the wrap.
	var agg bytes.Buffer
	for i, tm := range []uint32{0xfffffff6, 0x0000000a} {
		tag := flvio.Tag{Type: flvio.TAG_AMF0, Time: tm, Data: []byte{byte(i)}}
		if err := flvio.WriteTag(&agg, tag, make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
	}

	var b chunks
	b.type0(5, 0xf0000000, 1, msgtypeidDataMsgAMF0, 1)
	b.WriteByte(0)
	b.type0(5, 0xfffffff6, agg.Len(), msgtypeidAggregate, 1)
	b.Write(agg.Bytes())
	c := memConn(b.Bytes(), true, StageDataStart)
	c.ReadMaxChunkSize = agg.Len()
	got, _ := readTagTimes(t, c)
	want := []int64{0xf0000000, w - 10, w + 10}
	if !eq(got, want) {
		t.Fatalf("times = %#x, want %#x", got, want)
	}
}

// pipeServer runs srv on one end of a net.Pipe and returns the other.
func pipeServer(t *testing.T, srv *Server) (client net.Conn, done chan struct{}) {
	t.Helper()
	cnc, snc := net.Pipe()
	done = make(chan struct{})
	go func() {
		defer close(done)
		srv.HandleNetConn(snc)
	}()
	t.Cleanup(func() {
		cnc.Close()
		snc.Close()
	})
	return cnc, done
}

func TestHandshakeTimeout(t *testing.T) {
	handshake := func(nc net.Conn) {
		c := NewConn(&bufReadWriter{Reader: bufio.NewReader(nc), Writer: bufio.NewWriter(nc)})
		if err := c.handshakeClient(); err != nil {
			t.Errorf("client handshake: %v", err)
		}
		c.flushWrite()
	}

	for _, tc := range []struct {
		name  string
		after func(nc net.Conn) // what the peer does before stalling
	}{
		{"silent peer", func(net.Conn) {}},
		{"stall after handshake", handshake},
		{"stall after connect", func(nc net.Conn) {
			handshake(nc)
			c := NewConn(&bufReadWriter{Reader: bufio.NewReader(nc), Writer: bufio.NewWriter(nc)})
			c.Stage = StageHandshakeDone
			go io.Copy(io.Discard, nc) // take the server's replies
			if err := c.writeCommand(3, 0, "connect", 1, flvio.AMFMap{{K: "app", V: "live"}}); err != nil {
				t.Errorf("connect: %v", err)
			}
			c.flushWrite()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewServer()
			srv.HandshakeTimeout = 150 * time.Millisecond
			failed := make(chan struct{}, 1)
			srv.LogEvent = func(c *Conn, nc net.Conn, e int) {
				if e == EventHandshakeFailed {
					failed <- struct{}{}
				}
			}
			srv.HandleConn = func(c *Conn, nc net.Conn) { t.Error("HandleConn called for a stalled peer") }

			cnc, done := pipeServer(t, srv)
			start := time.Now()
			tc.after(cnc)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("server still waiting on a stalled peer")
			}
			if el := time.Since(start); el < 100*time.Millisecond {
				t.Fatalf("gave up after %v, before the timeout", el)
			}
			select {
			case <-failed:
			default:
				t.Fatal("no EventHandshakeFailed")
			}
		})
	}
}

func TestHandshakeTimeoutDefault(t *testing.T) {
	if s := NewServer(); s.HandshakeTimeout != DefaultHandshakeTimeout || DefaultHandshakeTimeout != 15*time.Second {
		t.Fatalf("NewServer().HandshakeTimeout = %v", s.HandshakeTimeout)
	}
	for _, d := range []time.Duration{0, -time.Second} {
		if got := (&Server{HandshakeTimeout: d}).handshakeTimeout(); got != DefaultHandshakeTimeout {
			t.Fatalf("HandshakeTimeout %v: handshakeTimeout() = %v, want the default", d, got)
		}
	}
	if got := (&Server{HandshakeTimeout: time.Second}).handshakeTimeout(); got != time.Second {
		t.Fatalf("handshakeTimeout() = %v, want 1s", got)
	}
}

// deadlineConn records the deadlines set on a net.Conn.
type deadlineConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (d *deadlineConn) SetDeadline(t time.Time) error {
	d.mu.Lock()
	d.deadlines = append(d.deadlines, t)
	d.mu.Unlock()
	return d.Conn.SetDeadline(t)
}

// A zero-value Server puts the default deadline on the whole pre-publish
// phase and clears it before HandleConn.
func TestHandshakeDeadlineSetAndCleared(t *testing.T) {
	var dc *deadlineConn
	handled := make(chan []time.Time, 1)
	srv := &Server{
		ReplaceRawConn: func(nc net.Conn) net.Conn {
			dc = &deadlineConn{Conn: nc}
			return dc
		},
		HandleConn: func(c *Conn, nc net.Conn) {
			dc.mu.Lock()
			handled <- append([]time.Time(nil), dc.deadlines...)
			dc.mu.Unlock()
		},
	}
	cnc, _ := pipeServer(t, srv)
	start := time.Now()
	u, _ := url.Parse("rtmp://example.com/live/key")
	cl := NewClient()
	cl.HandshakeTimeout = 2 * time.Second
	go cl.FromNetConn(cnc, u, PrepareWriting)

	var ds []time.Time
	select {
	case ds = <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("publish did not reach HandleConn")
	}
	if len(ds) != 2 {
		t.Fatalf("deadlines = %v, want one set and one cleared", ds)
	}
	if want := start.Add(DefaultHandshakeTimeout); ds[0].Before(want.Add(-time.Second)) || ds[0].After(want.Add(time.Second)) {
		t.Fatalf("deadline %v, want about %v", ds[0], want)
	}
	if !ds[1].IsZero() {
		t.Fatalf("deadline not cleared: %v", ds[1])
	}
}

// End to end over a pipe: publish through Client, read through Server, with
// packet times crossing the 32-bit wrap. Also proves the handshake deadline
// is cleared once publish is through.
func TestPublishAcrossTimestampWrap(t *testing.T) {
	const timeout = 150 * time.Millisecond
	wrap := time.Duration(1<<32) * time.Millisecond
	sent := []time.Duration{wrap - time.Hour} // the stream has been running
	for tm := wrap - 200*time.Millisecond; tm <= wrap+200*time.Millisecond; tm += 40 * time.Millisecond {
		sent = append(sent, tm)
	}

	type result struct {
		times []time.Duration
		url   string
		err   error
	}
	res := make(chan result, 1)
	srv := NewServer()
	srv.HandshakeTimeout = timeout
	srv.HandleConn = func(c *Conn, nc net.Conn) {
		var r result
		defer func() { res <- r }()
		if !c.Publishing {
			r.err = errors.New("not publishing")
			return
		}
		r.url = c.URL.String()
		time.Sleep(3 * timeout) // a deadline left in place would now fire
		for len(r.times) < len(sent) {
			pkt, err := c.ReadPacket()
			if err != nil {
				r.err = err
				return
			}
			if pkt.Type == av.H264 {
				r.times = append(r.times, pkt.Time)
			}
		}
	}

	cnc, _ := pipeServer(t, srv)
	u, _ := url.Parse("rtmp://example.com/live/key")
	cl := NewClient()
	cl.HandshakeTimeout = 2 * time.Second
	c, err := cl.FromNetConn(cnc, u, PrepareWriting)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	for _, tm := range sent {
		if err := c.WritePacket(av.Packet{Type: av.H264, Time: tm, Data: []byte{0, 0, 0, 1, 0x65}}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := c.flushWrite(); err != nil {
		t.Fatal(err)
	}

	var r result
	select {
	case r = <-res:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive the packets")
	}
	if r.err != nil {
		t.Fatalf("server read: %v", r.err)
	}
	if r.url != "rtmp://example.com/live/key" {
		t.Fatalf("url = %q", r.url)
	}
	if len(r.times) != len(sent) {
		t.Fatalf("got %d packets, want %d", len(r.times), len(sent))
	}
	for i := range sent {
		if r.times[i] != sent[i] {
			t.Fatalf("packet %d: time %v, want %v", i, r.times[i], sent[i])
		}
	}
}

// publishAndRead publishes pkts through Client to Server over a pipe and
// returns the packets the server reads.
func publishAndRead(t *testing.T, pkts []av.Packet) []av.Packet {
	t.Helper()
	type result struct {
		pkts []av.Packet
		err  error
	}
	res := make(chan result, 1)
	srv := NewServer()
	srv.HandleConn = func(c *Conn, nc net.Conn) {
		var r result
		defer func() { res <- r }()
		for len(r.pkts) < len(pkts) {
			pkt, err := c.ReadPacket()
			if err != nil {
				r.err = err
				return
			}
			r.pkts = append(r.pkts, pkt)
		}
	}
	cnc, _ := pipeServer(t, srv)
	u, _ := url.Parse("rtmp://example.com/live/key")
	cl := NewClient()
	cl.HandshakeTimeout = 2 * time.Second
	c, err := cl.FromNetConn(cnc, u, PrepareWriting)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	for _, pkt := range pkts {
		if err := c.WritePacket(pkt); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := c.flushWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-res:
		if r.err != nil {
			t.Fatalf("server read: %v", r.err)
		}
		return r.pkts
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive the packets")
	}
	return nil
}

// Encoders often start video slightly negative (B-frames) next to audio
// at 0. The small steps back below zero must stay small, not jump 2^32 ms
// ahead and leave audio and video 49.7 days apart.
func TestNegativeStartKeepsAVInSync(t *testing.T) {
	ms := time.Millisecond
	video := func(tm time.Duration) av.Packet {
		return av.Packet{Type: av.H264, Time: tm, Data: []byte{0, 0, 0, 1, 0x65}}
	}
	audio := func(tm time.Duration) av.Packet {
		return av.Packet{Type: av.AAC, Time: tm, Data: []byte{0x21, 0x10}}
	}
	for _, tc := range []struct {
		name string
		pkts []av.Packet
	}{
		{"audio first", []av.Packet{audio(0), video(-66 * ms), video(-33 * ms), video(0), audio(23 * ms), video(33 * ms), audio(46 * ms)}},
		{"video first", []av.Packet{video(-66 * ms), audio(0), video(-33 * ms), video(0), audio(23 * ms), video(33 * ms)}},
		{"audio jitter below zero", []av.Packet{audio(0), video(0), audio(-2 * ms), audio(21 * ms), video(33 * ms)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := publishAndRead(t, tc.pkts)
			for i := range tc.pkts {
				if got[i].Type != tc.pkts[i].Type || got[i].Time != tc.pkts[i].Time {
					t.Fatalf("packet %d: %v at %v, want %v at %v", i, got[i].Type, got[i].Time, tc.pkts[i].Type, tc.pkts[i].Time)
				}
			}
		})
	}
}

// Commands and control messages carry timestamp 0 whatever the stream
// time. One on a new chunk stream late in a stream is read as 0 and does
// not move the connection's time, so chunk streams opened later for media
// still start in the right epoch.
func TestTimestampZeroOnNewChunkStreamLate(t *testing.T) {
	const day = 24 * 60 * 60 * 1000
	const late = 40 * day // past 2^31 ms, before 2^32 ms
	var b chunks
	b.type0(6, late, 1, msgtypeidVideoMsg, 1)
	b.WriteByte(0x17)
	b.type0(3, 0, 1, msgtypeidUserControl+100, 0) // unknown type: not handled as an event
	b.WriteByte(0)
	b.type0(7, late+40, 1, msgtypeidDataMsgAMF0, 1) // new chunk stream for data
	b.WriteByte(5)
	b.type0(3, late+80, 1, msgtypeidAudioMsg, 1) // command chunk stream reused for audio
	b.WriteByte(0xaf)

	c := memConn(b.Bytes(), true, StageDataStart)
	msgs := readAll(t, c)
	var got []int64
	for _, m := range msgs {
		got = append(got, m.time64)
	}
	want := []int64{late, 0, late + 40, late + 80}
	if !eq(got, want) {
		t.Fatalf("times = %d, want %d", got, want)
	}
	if c.readtime64 != late+80 {
		t.Fatalf("connection time = %d, want %d", c.readtime64, late+80)
	}

	// A first message at 0 on a new chunk stream 30 days in, with
	// timestamp 0 within 2^31 ms of the connection time, stays at 0.
	b.Reset()
	b.type0(6, 30*day, 1, msgtypeidVideoMsg, 1)
	b.WriteByte(0x17)
	b.type0(4, 0, 1, msgtypeidCommandMsgAMF0+100, 0)
	b.WriteByte(0)
	c = memConn(b.Bytes(), true, StageDataStart)
	msgs = readAll(t, c)
	if msgs[1].time64 != 0 || c.readtime64 != 30*day {
		t.Fatalf("time = %d, connection time = %d", msgs[1].time64, c.readtime64)
	}
}

// A message longer than the chunk size, with an extended timestamp near
// the wrap: its type 3 continuation chunks repeat the 4-byte extended
// timestamp (as the spec and most encoders do) or leave it out (as some
// do). Either way the data reassembles intact at the right time.
func TestMultiChunkExtendedTimestampAcrossWrap(t *testing.T) {
	const w = int64(1) << 32
	const chunk = 128
	for _, repeat := range []bool{true, false} {
		var b chunks
		var payloads [][]byte
		send := func(first func(), ts uint32, n int, seed byte) {
			p := payload(n, seed)
			payloads = append(payloads, p)
			first()
			for off := 0; off < len(p); off += chunk {
				if off > 0 {
					b.type3(6)
					if repeat {
						b.u32be(ts)
					}
				}
				end := off + chunk
				if end > len(p) {
					end = len(p)
				}
				b.Write(p[off:end])
			}
		}
		const prime = 0xf0000000
		b.type0(6, prime, 1, msgtypeidVideoMsg, 1)
		b.WriteByte(0x17)
		payloads = append(payloads, []byte{0x17})

		before := uint32(0xffffff80)
		send(func() { b.type0(6, before, 3*chunk+10, msgtypeidVideoMsg, 1) }, before, 3*chunk+10, 0x10)
		// Type 3 starting a new message (same length and type) after a
		// type 0 with an extended timestamp: the 4-byte field holds the
		// new absolute timestamp.
		after := uint32(0x00000040)
		send(func() { b.type3(6); b.u32be(after) }, after, 3*chunk+10, 0x20)

		c := memConn(b.Bytes(), true, StageDataStart)
		msgs := readAll(t, c)
		if len(msgs) != 3 {
			t.Fatalf("repeat=%v: got %d messages, want 3", repeat, len(msgs))
		}
		wantTs := []int64{prime, int64(before), w + int64(after)}
		for i, m := range msgs {
			if !bytes.Equal(m.msgdata, payloads[i]) {
				t.Fatalf("repeat=%v: message %d data differs (%d bytes, want %d)", repeat, i, len(m.msgdata), len(payloads[i]))
			}
			if m.time64 != wantTs[i] || m.timenow != uint32(wantTs[i]) {
				t.Fatalf("repeat=%v: message %d time64=%#x timenow=%#x, want %#x", repeat, i, m.time64, m.timenow, wantTs[i])
			}
		}
	}
}
