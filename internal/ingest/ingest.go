// Package ingest terminates device TCP connections: one goroutine per
// connection reads length-prefixed telemetry frames, decodes them, and hands
// them to the pipeline. Malformed input closes the connection (a misbehaving
// device must not be able to wedge an ingest node).
package ingest

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

// Sink is where decoded frames go (implemented by the pipeline).
type Sink interface {
	Submit(telemetry.Frame) bool
}

// Stats are ingest counters for /metrics.
type Stats struct {
	ConnectionsOpened atomic.Uint64
	ConnectionsActive atomic.Int64
	FramesDecoded     atomic.Uint64
	DecodeErrors      atomic.Uint64
}

// Server accepts device connections and streams frames into the sink.
type Server struct {
	sink  Sink
	log   *slog.Logger
	Stats Stats

	readTimeout time.Duration
	listener    net.Listener
	wg          sync.WaitGroup
}

func NewServer(sink Sink, log *slog.Logger) *Server {
	return &Server{sink: sink, log: log, readTimeout: 30 * time.Second}
}

// Listen binds addr and returns the bound address (useful with ":0" in tests).
func (s *Server) Listen(addr string) (net.Addr, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.listener = ln
	return ln.Addr(), nil
}

// Serve accepts connections until ctx is cancelled, then waits for all
// connection handlers to finish.
func (s *Server) Serve(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		s.listener.Close() // unblocks Accept
	}()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break // clean shutdown
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			s.wg.Wait()
			return err
		}
		s.Stats.ConnectionsOpened.Add(1)
		s.Stats.ConnectionsActive.Add(1)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.Stats.ConnectionsActive.Add(-1)
			s.handle(ctx, conn)
		}()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) handle(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	var (
		lenBuf  [2]byte
		payload [telemetry.MaxPayload]byte
		frame   telemetry.Frame
	)
	frame.Readings = make([]telemetry.Reading, 0, telemetry.MaxReadings)

	for {
		if ctx.Err() != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(s.readTimeout))

		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				s.log.Debug("connection read ended", "remote", conn.RemoteAddr(), "err", err)
			}
			return
		}
		n := int(binary.BigEndian.Uint16(lenBuf[:]))
		if n == 0 || n > telemetry.MaxPayload {
			s.Stats.DecodeErrors.Add(1)
			s.log.Warn("oversized or empty frame; closing connection",
				"remote", conn.RemoteAddr(), "len", n)
			return
		}
		if _, err := io.ReadFull(conn, payload[:n]); err != nil {
			s.Stats.DecodeErrors.Add(1)
			return
		}
		if err := telemetry.DecodePayload(payload[:n], &frame); err != nil {
			s.Stats.DecodeErrors.Add(1)
			s.log.Warn("bad frame; closing connection",
				"remote", conn.RemoteAddr(), "err", err)
			return
		}
		s.Stats.FramesDecoded.Add(1)
		// The decode buffer is reused for the next frame, but the sink hands
		// the frame to another goroutine — copy the readings at the ownership
		// boundary so the pipeline never sees a mutated slice.
		s.sink.Submit(telemetry.Frame{
			DeviceID:  frame.DeviceID,
			Timestamp: frame.Timestamp,
			Readings:  append([]telemetry.Reading(nil), frame.Readings...),
		})
	}
}
