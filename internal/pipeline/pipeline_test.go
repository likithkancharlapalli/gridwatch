package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/alerts"
	"github.com/likithkancharlapalli/gridwatch/internal/store"
	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

func TestDetectorIgnoresWarmupAndStableSeries(t *testing.T) {
	values := make([]float64, 200)
	for i := range values {
		values[i] = 750 + float64(i%3) // tiny stable wobble
	}
	if _, anomalies := ObserveForTest(values); anomalies != 0 {
		t.Errorf("stable series produced %d anomalies, want 0", anomalies)
	}
}

func TestDetectorFlagsLargeShift(t *testing.T) {
	values := make([]float64, 0, 120)
	for i := 0; i < 100; i++ {
		values = append(values, 750+float64(i%5)) // establish baseline
	}
	for i := 0; i < 20; i++ {
		values = append(values, 250) // massive sag
	}
	if _, anomalies := ObserveForTest(values); anomalies == 0 {
		t.Error("large shift produced no anomalies")
	}
}

func TestDetectorNoVerdictsDuringWarmup(t *testing.T) {
	// Wild values, but fewer than warmup samples: no verdicts allowed.
	values := []float64{1, 1000, -50, 900, 2, 800}
	if _, anomalies := ObserveForTest(values); anomalies != 0 {
		t.Errorf("warmup produced %d anomalies, want 0", anomalies)
	}
}

func TestPipelineEndToEnd(t *testing.T) {
	st := store.New(4, 128)
	am := alerts.NewManager(alerts.Config{FireAfter: 5, ResolveAfter: 5})
	p := New(st, am, 1024)

	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)

	base := time.Unix(1000, 0)
	// Baseline then a sustained temperature spike on one device.
	for i := 0; i < 100; i++ {
		ok := p.Submit(telemetry.Frame{
			DeviceID:  "megapack-7",
			Timestamp: base.Add(time.Duration(i) * time.Second),
			Readings:  []telemetry.Reading{{Metric: telemetry.TempC, Value: 25 + float64(i%2)}},
		})
		if !ok {
			t.Fatal("queue rejected frame unexpectedly")
		}
	}
	for i := 0; i < 30; i++ {
		p.Submit(telemetry.Frame{
			DeviceID:  "megapack-7",
			Timestamp: base.Add(time.Duration(100+i) * time.Second),
			Readings:  []telemetry.Reading{{Metric: telemetry.TempC, Value: 95}},
		})
	}

	cancel()
	p.Wait() // graceful drain

	if got := p.Stats.FramesProcessed.Load(); got != 130 {
		t.Errorf("frames processed = %d, want 130", got)
	}
	points := st.Recent("megapack-7", telemetry.TempC, 5)
	if len(points) != 5 || points[len(points)-1].Value != 95 {
		t.Errorf("store tail = %+v, want trailing 95s", points)
	}

	active := am.Active()
	if len(active) == 0 {
		t.Fatal("sustained spike fired no alert")
	}
	if active[0].DeviceID != "megapack-7" || active[0].MetricName != "temp_c" {
		t.Errorf("alert = %+v, want megapack-7/temp_c", active[0])
	}
}

func TestBackpressureDropsInsteadOfBlocking(t *testing.T) {
	st := store.New(1, 8)
	am := alerts.NewManager(alerts.Config{})
	p := New(st, am, 2) // tiny queue, workers never started

	dropped := 0
	for i := 0; i < 10; i++ {
		if !p.Submit(telemetry.Frame{DeviceID: "d", Readings: []telemetry.Reading{{Metric: telemetry.Voltage, Value: 1}}}) {
			dropped++
		}
	}
	if dropped != 8 {
		t.Errorf("dropped = %d, want 8 (queue depth 2)", dropped)
	}
	if got := p.Stats.FramesDropped.Load(); got != 8 {
		t.Errorf("dropped counter = %d, want 8", got)
	}
}

func BenchmarkPipelineThroughput(b *testing.B) {
	st := store.New(8, 1024)
	am := alerts.NewManager(alerts.Config{})
	p := New(st, am, 65536)
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)
	defer func() { cancel(); p.Wait() }()

	frame := telemetry.Frame{
		DeviceID:  "bench-device",
		Timestamp: time.Unix(1000, 0),
		Readings: []telemetry.Reading{
			{Metric: telemetry.Voltage, Value: 750},
			{Metric: telemetry.TempC, Value: 25},
			{Metric: telemetry.StateOfCharge, Value: 80},
			{Metric: telemetry.PowerKW, Value: 200},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for !p.Submit(frame) {
			// spin until the worker drains; keeps the benchmark honest
		}
	}
}
