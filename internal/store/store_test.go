package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

func ts(sec int) time.Time { return time.Unix(int64(sec), 0) }

func TestAppendAndRecent(t *testing.T) {
	s := New(4, 8)
	for i := 1; i <= 3; i++ {
		s.Append("dev-a", ts(i), []telemetry.Reading{{Metric: telemetry.Voltage, Value: float64(i * 100)}})
	}

	points := s.Recent("dev-a", telemetry.Voltage, 10)
	if len(points) != 3 {
		t.Fatalf("got %d points, want 3", len(points))
	}
	for i, p := range points {
		if p.Value != float64((i+1)*100) {
			t.Errorf("point %d = %v, want %v (oldest first)", i, p.Value, (i+1)*100)
		}
	}
}

func TestRingOverwritesOldest(t *testing.T) {
	s := New(1, 4)
	for i := 1; i <= 10; i++ {
		s.Append("dev-a", ts(i), []telemetry.Reading{{Metric: telemetry.TempC, Value: float64(i)}})
	}
	points := s.Recent("dev-a", telemetry.TempC, 100)
	if len(points) != 4 {
		t.Fatalf("got %d points, want ring capacity 4", len(points))
	}
	want := []float64{7, 8, 9, 10}
	for i, p := range points {
		if p.Value != want[i] {
			t.Errorf("point %d = %v, want %v", i, p.Value, want[i])
		}
	}
}

func TestUnknownDeviceReturnsNil(t *testing.T) {
	s := New(2, 4)
	if got := s.Recent("nope", telemetry.Voltage, 5); got != nil {
		t.Errorf("got %v, want nil for unknown device", got)
	}
}

func TestDevicesSummary(t *testing.T) {
	s := New(4, 8)
	s.Append("a", ts(5), []telemetry.Reading{{Metric: telemetry.Voltage, Value: 750}})
	s.Append("b", ts(9), []telemetry.Reading{{Metric: telemetry.TempC, Value: 30}})

	devices := s.Devices()
	if len(devices) != 2 {
		t.Fatalf("got %d devices, want 2", len(devices))
	}
	byID := map[string]DeviceInfo{}
	for _, d := range devices {
		byID[d.DeviceID] = d
	}
	if byID["a"].Latest["voltage"] != 750 {
		t.Errorf("device a latest voltage = %v", byID["a"].Latest["voltage"])
	}
	if !byID["b"].LastSeen.Equal(ts(9)) {
		t.Errorf("device b last seen = %v", byID["b"].LastSeen)
	}
}

// Concurrent writers on many devices with concurrent readers; run with -race.
func TestConcurrentAccess(t *testing.T) {
	s := New(8, 64)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := fmt.Sprintf("dev-%d", w)
			for i := 0; i < 500; i++ {
				s.Append(id, ts(i), []telemetry.Reading{{Metric: telemetry.PowerKW, Value: float64(i)}})
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = s.Devices()
				_ = s.Recent("dev-3", telemetry.PowerKW, 32)
			}
		}()
	}
	wg.Wait()
}
