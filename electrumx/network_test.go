package electrumx

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// chanConn is a fake net.Conn whose Read is driven by a channel, so that a
// goroutine reading from it (the listen loop) blocks on a bubble channel
// operation rather than real network I/O. This keeps the connection
// synctest-friendly: synctest.Wait can observe the read loop as durably
// blocked.
type chanConn struct {
	reads chan []byte // each element is returned by successive Read calls
	rem   []byte
}

func (c *chanConn) Read(p []byte) (int, error) {
	if len(c.rem) == 0 {
		b, ok := <-c.reads
		if !ok {
			return 0, io.EOF
		}
		c.rem = b
	}
	n := copy(p, c.rem)
	c.rem = c.rem[n:]
	return n, nil
}

func (c *chanConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *chanConn) Close() error                     { return nil }
func (c *chanConn) LocalAddr() net.Addr              { return fakeAddr{} }
func (c *chanConn) RemoteAddr() net.Addr             { return fakeAddr{} }
func (c *chanConn) SetDeadline(time.Time) error      { return nil }
func (c *chanConn) SetReadDeadline(time.Time) error  { return nil }
func (c *chanConn) SetWriteDeadline(time.Time) error { return nil }

type fakeAddr struct{}

func (fakeAddr) Network() string { return "fake" }
func (fakeAddr) String() string  { return "fake" }

func newTestConn(sc *ServerConn, conn net.Conn, cancel context.CancelFunc) {
	sc.conn = conn
	sc.cancel = cancel
	sc.done = make(chan struct{})
	sc.debug = disabledPrinter
	sc.respHandlers = make(map[uint64]chan *response)
	sc.scripthashNotify = make(chan *ScripthashStatusResult, 1)
	sc.headersNotify = make(chan *HeadersNotifyResult, 1)
}

// assertListenReleasedOnShutdown drives the listen loop until it is durably
// blocked on a notify send (the consumer never reads the notify channels),
// then shuts the connection down and asserts that listen returns.
//
// This is a regression test for a goroutine + memory leak: the listen loop
// forwards header/scripthash notifications to a small (cap-1) channel with an
// unguarded blocking send. If the consumer stops reading — e.g. the pool keeps
// a still-subscribed connection but the block/address tracker has rotated to
// another peer — the send blocks. Shutdown()/context cancellation CANNOT
// interrupt a blocked channel send, and listen only checks ctx between reads,
// so the goroutine is stranded forever, pinning its bufio read buffer and the
// connection. listen must abort an in-flight notify send when the connection
// context is cancelled.
func assertListenReleasedOnShutdown(t *testing.T, notification string) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		conn := &chanConn{reads: make(chan []byte, 1)}
		ctx, cancel := context.WithCancel(context.Background())
		var sc ServerConn
		newTestConn(&sc, conn, cancel)

		listenStopped := make(chan struct{})
		go func() {
			sc.listen(ctx)
			close(listenStopped)
		}()

		conn.reads <- []byte(notification)

		// Wait until every bubble goroutine is durably blocked: listen has
		// consumed the notification, filled the cap-1 buffer with the first
		// result, and is now parked on the second notify send.
		synctest.Wait()

		// Shutting down must release listen.
		sc.Shutdown()
		synctest.Wait()

		select {
		case <-listenStopped:
		default:
			t.Fatal("listen did not return after Shutdown: blocked on a notify send (goroutine + read-buffer leak)")
		}
	})
}

// TestListenReadsMessageLargerThanBuffer guards the reduced read buffer: a
// single notification larger than readBufferSize must still be received intact,
// because bufio.ReadBytes accumulates across reads (the buffer is a batching
// hint, never a message-size cap).
func TestListenReadsMessageLargerThanBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 2*readBufferSize bytes of hex => the message far exceeds the buffer.
		bigHex := strings.Repeat("ab", readBufferSize)
		msg := `{"jsonrpc":"2.0","method":"blockchain.headers.subscribe","params":[{"height":1,"hex":"` + bigHex + `"}]}` + "\n"

		conn := &chanConn{reads: make(chan []byte, 1)}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var sc ServerConn
		newTestConn(&sc, conn, cancel)
		go sc.listen(ctx)

		conn.reads <- []byte(msg)
		synctest.Wait()

		select {
		case r := <-sc.headersNotify:
			if r.Hex != bigHex {
				t.Fatalf("header hex corrupted: got %d bytes, want %d", len(r.Hex), len(bigHex))
			}
		default:
			t.Fatal("notification larger than read buffer was not delivered")
		}

		// Release the listen goroutine (EOF on next read) so the bubble drains.
		close(conn.reads)
		synctest.Wait()
	})
}

func TestListenReleasedOnShutdownDuringHeadersNotify(t *testing.T) {
	// One notification carrying two headers: the first fills the cap-1 buffer,
	// the second blocks the listen goroutine on the send.
	assertListenReleasedOnShutdown(t,
		`{"jsonrpc":"2.0","method":"blockchain.headers.subscribe","params":[{"height":1,"hex":"00"},{"height":2,"hex":"00"}]}`+"\n")
}

func TestListenReleasedOnShutdownDuringScripthashNotify(t *testing.T) {
	// Two scripthash notifications: the first fills the cap-1 buffer, the
	// second blocks the listen goroutine on the send.
	assertListenReleasedOnShutdown(t,
		`{"jsonrpc":"2.0","method":"blockchain.scripthash.subscribe","params":["aa","11"]}`+"\n"+
			`{"jsonrpc":"2.0","method":"blockchain.scripthash.subscribe","params":["bb","22"]}`+"\n")
}
