// Package store keeps recent telemetry in memory: one fixed-size ring buffer
// per (device, metric) series. Bounded memory, O(1) writes, and lock-sharded
// reads so API queries never stall the ingest path.
package store

import (
	"sync"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

// Point is one stored sample.
type Point struct {
	Timestamp time.Time `json:"ts"`
	Value     float64   `json:"value"`
}

// ring is a fixed-capacity circular buffer of points.
type ring struct {
	buf   []Point
	head  int // next write position
	count int
}

func newRing(capacity int) *ring { return &ring{buf: make([]Point, capacity)} }

func (r *ring) push(p Point) {
	r.buf[r.head] = p
	r.head = (r.head + 1) % len(r.buf)
	if r.count < len(r.buf) {
		r.count++
	}
}

// snapshot returns up to n most recent points, oldest first.
func (r *ring) snapshot(n int) []Point {
	if n > r.count {
		n = r.count
	}
	out := make([]Point, n)
	start := r.head - n
	if start < 0 {
		start += len(r.buf)
	}
	for i := 0; i < n; i++ {
		out[i] = r.buf[(start+i)%len(r.buf)]
	}
	return out
}

type series struct {
	rings [telemetry.NumMetrics]*ring
	last  time.Time
}

type shard struct {
	mu      sync.RWMutex
	devices map[string]*series
}

// Store is a sharded in-memory time-series store. Writers for a given device
// always land on the same shard (the pipeline routes by device hash), and API
// readers take only that shard's RLock, so contention stays local.
type Store struct {
	shards   []shard
	capacity int
}

// New creates a store with `shards` lock shards and `capacity` points per
// (device, metric) ring.
func New(shards, capacity int) *Store {
	s := &Store{shards: make([]shard, shards), capacity: capacity}
	for i := range s.shards {
		s.shards[i].devices = make(map[string]*series)
	}
	return s
}

// NumShards returns the shard count (the pipeline aligns its workers to it).
func (s *Store) NumShards() int { return len(s.shards) }

func (s *Store) shardFor(deviceID string) *shard {
	return &s.shards[fnv32(deviceID)%uint32(len(s.shards))]
}

// Append records readings from one frame.
func (s *Store) Append(deviceID string, ts time.Time, readings []telemetry.Reading) {
	sh := s.shardFor(deviceID)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	ser := sh.devices[deviceID]
	if ser == nil {
		ser = &series{}
		for i := range ser.rings {
			ser.rings[i] = newRing(s.capacity)
		}
		sh.devices[deviceID] = ser
	}
	if ts.After(ser.last) {
		ser.last = ts
	}
	for _, r := range readings {
		ser.rings[r.Metric].push(Point{Timestamp: ts, Value: r.Value})
	}
}

// Recent returns up to n recent points for one device metric, oldest first.
func (s *Store) Recent(deviceID string, m telemetry.Metric, n int) []Point {
	sh := s.shardFor(deviceID)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	ser := sh.devices[deviceID]
	if ser == nil {
		return nil
	}
	return ser.rings[m].snapshot(n)
}

// DeviceInfo summarizes one device for fleet listings.
type DeviceInfo struct {
	DeviceID string             `json:"device_id"`
	LastSeen time.Time          `json:"last_seen"`
	Latest   map[string]float64 `json:"latest"`
}

// Devices returns a summary of every known device.
func (s *Store) Devices() []DeviceInfo {
	var out []DeviceInfo
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for id, ser := range sh.devices {
			info := DeviceInfo{DeviceID: id, LastSeen: ser.last, Latest: make(map[string]float64)}
			for m := range ser.rings {
				if pts := ser.rings[m].snapshot(1); len(pts) == 1 {
					info.Latest[telemetry.Metric(m).String()] = pts[0].Value
				}
			}
			out = append(out, info)
		}
		sh.mu.RUnlock()
	}
	return out
}

// fnv32 is a tiny inline FNV-1a; devices hash the same way everywhere.
func fnv32(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// ShardIndex exposes the device→shard mapping for the pipeline.
func (s *Store) ShardIndex(deviceID string) int {
	return int(fnv32(deviceID) % uint32(len(s.shards)))
}
