package electrumx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
// because readMessage accumulates across reads (the buffer is a batching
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

// TestHeadersNotifyOverwritesLatest guards the latest-value semantics of the
// headers notify channel: a flood of header notifications with no consumer
// draining the channel must NOT block the listen goroutine (headers are a
// latest-tip-wins stream), and the channel must retain the NEWEST header,
// overwriting older undelivered ones. Under the previous cap-1 blocking send
// the second notification would wedge listen, so this fails against that code.
func TestHeadersNotifyOverwritesLatest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &chanConn{reads: make(chan []byte, 4)}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var sc ServerConn
		newTestConn(&sc, conn, cancel)

		listenStopped := make(chan struct{})
		go func() {
			sc.listen(ctx)
			close(listenStopped)
		}()

		headerNotify := func(height int) string {
			return fmt.Sprintf(`{"jsonrpc":"2.0","method":"blockchain.headers.subscribe","params":[{"height":%d,"hex":"00"}]}`+"\n", height)
		}
		// Tips 1..3 arrive while nobody reads headersNotify (cap 1).
		const latest = 3
		for h := 1; h <= latest; h++ {
			conn.reads <- []byte(headerNotify(h))
		}
		synctest.Wait()

		// Read the retained tip before releasing listen (its deferred
		// closeHeadersNotify closes the channel on exit). Capture now, assert
		// after the bubble is drained so a Fatal never strands listen.
		var got *HeadersNotifyResult
		select {
		case got = <-sc.headersNotify:
		default:
		}

		// listen processed all tips without blocking and is parked on the next
		// read, not wedged on a send: EOF must release it.
		close(conn.reads)
		synctest.Wait()
		select {
		case <-listenStopped:
		default:
			t.Fatal("listen did not return on EOF (wedged on a notify send)")
		}

		if got == nil {
			t.Fatal("no header retained in headersNotify")
		}
		if got.Height != latest {
			t.Fatalf("headersNotify retained height %d, want newest (%d)", got.Height, latest)
		}
	})
}

func TestListenReleasedOnShutdownDuringScripthashNotify(t *testing.T) {
	// Two scripthash notifications: the first fills the cap-1 buffer, the
	// second blocks the listen goroutine on the send.
	assertListenReleasedOnShutdown(t,
		`{"jsonrpc":"2.0","method":"blockchain.scripthash.subscribe","params":["aa","11"]}`+"\n"+
			`{"jsonrpc":"2.0","method":"blockchain.scripthash.subscribe","params":["bb","22"]}`+"\n")
}

// Checks that a server streaming a message with no end cannot grow the read
// buffer past the process's memory. listen closes the connection once the
// message is longer than maxMessageSize.
func TestListenDropsAnOversizedMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunk = 1 << 20
		const oversized = 2 * maxMessageSize
		conn := &chanConn{reads: make(chan []byte)}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var sc ServerConn
		newTestConn(&sc, conn, cancel)
		listenStopped := make(chan struct{})
		go func() {
			sc.listen(ctx)
			close(listenStopped)
		}()

		// One message with no newline, sent until listen stops reading it.
		data := []byte(strings.Repeat("a", chunk))
	send:
		for sent := 0; sent < oversized; sent += chunk {
			select {
			case conn.reads <- data:
			case <-listenStopped:
				break send
			}
		}
		synctest.Wait()

		select {
		case <-listenStopped:
		default:
			close(conn.reads) // release listen so the bubble drains
			synctest.Wait()
			t.Fatalf("listen still reads a message of %d bytes", oversized)
		}
	})
}

func TestConnectServerDialsWithDial(t *testing.T) {
	const addr, proto = "fake:50001", "1.4"
	client, server := net.Pipe()
	defer server.Close()
	go func() {
		var req struct {
			ID uint64 `json:"id"`
		}
		if err := json.NewDecoder(server).Decode(&req); err != nil {
			return
		}
		fmt.Fprintf(server, `{"jsonrpc":"2.0","id":%d,"result":["fake 1.0",%q]}`+"\n", req.ID, proto)
	}()
	var dialed string
	opts := &ConnectOpts{Dial: func(_ context.Context, _, address string) (net.Conn, error) {
		dialed = address
		return client, nil
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sc, err := ConnectServer(ctx, ctx, addr, opts)
	if err != nil {
		t.Fatalf("ConnectServer: %v", err)
	}
	defer sc.Shutdown()
	if dialed != addr {
		t.Fatalf("Dial got address %q, want %q", dialed, addr)
	}
	if sc.Proto() != proto {
		t.Fatalf("negotiated protocol %q, want %q", sc.Proto(), proto)
	}
}

// Checks that ConnectServer returns its dial context's cause once that ends,
// while the version handshake waits on a server that never reads, or reads and
// never answers.
func TestConnectServerEndsTheHandshakeWithItsContext(t *testing.T) {
	for _, reads := range []bool{false, true} {
		t.Run(fmt.Sprintf("server reads: %v", reads), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, server := net.Pipe()
				defer server.Close()
				if reads {
					go func() { _, _ = io.Copy(io.Discard, server) }()
				}
				opts := &ConnectOpts{Dial: func(context.Context, string, string) (net.Conn, error) {
					return client, nil
				}}
				ctx, cancel := context.WithCancel(context.Background())
				connected := make(chan error, 1)
				go func() {
					_, err := ConnectServer(context.Background(), ctx, "fake:50001", opts)
					connected <- err
				}()
				synctest.Wait()
				select {
				case err := <-connected:
					t.Fatalf("ConnectServer returned before its context ended: %v", err)
				default:
				}
				cancel()
				synctest.Wait()
				select {
				case err := <-connected:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("ConnectServer returned %v, want context.Canceled", err)
					}
				default:
					t.Fatal("ConnectServer still waits on the server after its context ended")
				}
			})
		})
	}
}

// Checks that ConnectServer returns context.DeadlineExceeded when its dial
// context's deadline passes while the server never answers the handshake.
func TestConnectServerEndsTheHandshakeAtItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		go func() { _, _ = io.Copy(io.Discard, server) }()
		opts := &ConnectOpts{Dial: func(context.Context, string, string) (net.Conn, error) {
			return client, nil
		}}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := ConnectServer(context.Background(), ctx, "fake:50001", opts)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("ConnectServer returned %v, want context.DeadlineExceeded", err)
		}
	})
}
