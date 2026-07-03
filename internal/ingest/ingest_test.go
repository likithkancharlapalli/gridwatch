package ingest

import (
	"context"
	"encoding/binary"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

// collectSink records submitted frames.
type collectSink struct {
	mu     sync.Mutex
	frames []telemetry.Frame
}

func (c *collectSink) Submit(f telemetry.Frame) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frames = append(c.frames, f)
	return true
}

func (c *collectSink) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.frames)
}

func startServer(t *testing.T) (*Server, *collectSink, net.Addr, context.CancelFunc) {
	t.Helper()
	sink := &collectSink{}
	srv := NewServer(sink, slog.New(slog.DiscardHandler))
	addr, err := srv.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.Serve(ctx) }()
	return srv, sink, addr, cancel
}

func writeFrame(t *testing.T, conn net.Conn, f telemetry.Frame) {
	t.Helper()
	payload, err := telemetry.AppendFrame(nil, &f)
	if err != nil {
		t.Fatal(err)
	}
	var prefix [2]byte
	binary.BigEndian.PutUint16(prefix[:], uint16(len(payload)))
	if _, err := conn.Write(append(prefix[:], payload...)); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}

func TestIngestDecodesFramesFromMultipleConnections(t *testing.T) {
	srv, sink, addr, cancel := startServer(t)
	defer cancel()

	const conns, framesPerConn = 5, 20
	var wg sync.WaitGroup
	for c := 0; c < conns; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", addr.String())
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			for i := 0; i < framesPerConn; i++ {
				writeFrame(t, conn, telemetry.Frame{
					DeviceID:  "dev",
					Timestamp: time.Now(),
					Readings:  []telemetry.Reading{{Metric: telemetry.Voltage, Value: float64(i)}},
				})
			}
		}(c)
	}
	wg.Wait()

	waitFor(t, func() bool { return sink.count() == conns*framesPerConn })
	if got := srv.Stats.FramesDecoded.Load(); got != conns*framesPerConn {
		t.Errorf("frames decoded = %d, want %d", got, conns*framesPerConn)
	}
}

func TestMalformedFrameClosesConnection(t *testing.T) {
	srv, _, addr, cancel := startServer(t)
	defer cancel()

	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Length prefix says 3 bytes; payload has a bogus version byte.
	if _, err := conn.Write([]byte{0, 3, 99, 1, 'x'}); err != nil {
		t.Fatal(err)
	}

	// Server should close on us.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Error("expected connection to be closed after malformed frame")
	}
	waitFor(t, func() bool { return srv.Stats.DecodeErrors.Load() == 1 })
}

func TestOversizedFrameRejected(t *testing.T) {
	srv, _, addr, cancel := startServer(t)
	defer cancel()

	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var prefix [2]byte
	binary.BigEndian.PutUint16(prefix[:], uint16(telemetry.MaxPayload+100))
	if _, err := conn.Write(prefix[:]); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return srv.Stats.DecodeErrors.Load() == 1 })
}

func TestGracefulShutdownStopsAccepting(t *testing.T) {
	_, _, addr, cancel := startServer(t)

	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()

	cancel()
	waitFor(t, func() bool {
		c, err := net.DialTimeout("tcp", addr.String(), 100*time.Millisecond)
		if err != nil {
			return true
		}
		c.Close()
		return false
	})
}
