// Package pipeline is gridwatch's processing core: a sharded worker pool that
// consumes decoded frames, maintains per-series streaming statistics, flags
// anomalies, and feeds the store and alert manager.
//
// Concurrency model: frames are routed to a worker by hash(deviceID), so all
// samples for a given device are processed by exactly one goroutine. Detector
// state therefore needs no locks at all — the sharding *is* the
// synchronization. Only the store (read by the API) and the alert manager
// take locks.
package pipeline

import (
	"context"
	"math"
	"sync"
	"sync/atomic"

	"github.com/likithkancharlapalli/gridwatch/internal/alerts"
	"github.com/likithkancharlapalli/gridwatch/internal/store"
	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

// ewma tracks an exponentially weighted mean and variance for one series
// (a streaming, decayed variant of Welford's algorithm).
//
// It is *robust*: samples judged anomalous are NOT folded into the baseline.
// A naive EWMA contaminates itself during a sustained fault — the variance
// balloons to absorb the outliers and within a few samples the fault stops
// looking anomalous, so alerts with consecutive-sample hysteresis never fire.
// Freezing the baseline during anomalies keeps z-scores honest; a re-anchor
// threshold prevents a permanent regime change from being flagged forever.
type ewma struct {
	mean, variance float64
	samples        int
	outliers       int // consecutive anomalous samples not folded in
}

const (
	alpha = 0.05 // decay: newest sample carries 5% weight
	// warmup samples before anomaly verdicts are issued; prevents the first
	// few readings of a new series from all looking anomalous.
	warmup = 30
	// zThreshold is how many standard deviations from the running mean a
	// sample must be to count as anomalous.
	zThreshold = 4.0
	// minStdDev floors the denominator so a perfectly flat series doesn't
	// divide by ~zero and flag the first tiny wobble.
	minStdDev = 1e-6
	// rebaseAfter: consecutive outliers before the detector accepts the new
	// level as reality and re-anchors (a genuine regime change, not a fault).
	rebaseAfter = 240
)

// observe scores a sample against the running baseline and returns
// (zScore, anomalous). Anomalous samples do not update the baseline.
func (e *ewma) observe(v float64) (float64, bool) {
	e.samples++
	if e.samples == 1 {
		e.mean = v
		return 0, false
	}

	delta := v - e.mean
	std := math.Sqrt(e.variance)
	if std < minStdDev {
		std = minStdDev
	}
	z := delta / std

	anomalous := e.samples > warmup && math.Abs(z) >= zThreshold
	if anomalous {
		e.outliers++
		if e.outliers >= rebaseAfter {
			// The "anomaly" is the new normal: re-anchor and start over.
			*e = ewma{mean: v, samples: 1}
		}
		return z, true
	}

	e.outliers = 0
	e.mean += alpha * delta
	e.variance = (1 - alpha) * (e.variance + alpha*delta*delta)
	return z, false
}

type deviceState struct {
	detectors [telemetry.NumMetrics]ewma
}

// Stats are the pipeline's atomic counters, exposed on /metrics.
type Stats struct {
	FramesProcessed atomic.Uint64
	ReadingsScored  atomic.Uint64
	AnomaliesSeen   atomic.Uint64
	FramesDropped   atomic.Uint64 // ingest enqueued but pipeline queue full
}

// Pipeline routes frames to per-shard workers.
type Pipeline struct {
	store   *store.Store
	alerts  *alerts.Manager
	queues  []chan telemetry.Frame
	states  []map[string]*deviceState
	Stats   Stats
	wg      sync.WaitGroup
	started bool
}

// New creates a pipeline whose worker count equals the store's shard count,
// so the "one device, one goroutine" invariant lines up with store sharding.
func New(st *store.Store, am *alerts.Manager, queueDepth int) *Pipeline {
	n := st.NumShards()
	p := &Pipeline{
		store:  st,
		alerts: am,
		queues: make([]chan telemetry.Frame, n),
		states: make([]map[string]*deviceState, n),
	}
	for i := 0; i < n; i++ {
		p.queues[i] = make(chan telemetry.Frame, queueDepth)
		p.states[i] = make(map[string]*deviceState)
	}
	return p
}

// Start launches the workers; they exit when ctx is cancelled AND their
// queues have been drained (graceful shutdown loses nothing already accepted).
func (p *Pipeline) Start(ctx context.Context) {
	p.started = true
	for i := range p.queues {
		p.wg.Add(1)
		go func(shard int) {
			defer p.wg.Done()
			for {
				select {
				case f := <-p.queues[shard]:
					p.process(shard, f)
				case <-ctx.Done():
					// Drain whatever was accepted before shutdown.
					for {
						select {
						case f := <-p.queues[shard]:
							p.process(shard, f)
						default:
							return
						}
					}
				}
			}
		}(i)
	}
}

// Submit hands a decoded frame to its shard's worker. Non-blocking: under
// overload the frame is counted as dropped rather than stalling ingest —
// for live diagnostics, fresh data beats complete data.
func (p *Pipeline) Submit(f telemetry.Frame) bool {
	shard := p.store.ShardIndex(f.DeviceID)
	select {
	case p.queues[shard] <- f:
		return true
	default:
		p.Stats.FramesDropped.Add(1)
		return false
	}
}

// Wait blocks until all workers have exited (call after cancelling ctx).
func (p *Pipeline) Wait() { p.wg.Wait() }

func (p *Pipeline) process(shard int, f telemetry.Frame) {
	state := p.states[shard][f.DeviceID]
	if state == nil {
		state = &deviceState{}
		p.states[shard][f.DeviceID] = state
	}

	for _, r := range f.Readings {
		z, anomalous := state.detectors[r.Metric].observe(r.Value)
		if anomalous {
			p.Stats.AnomaliesSeen.Add(1)
		}
		p.alerts.Observe(f.DeviceID, r.Metric, anomalous, r.Value, z, f.Timestamp)
		p.Stats.ReadingsScored.Add(1)
	}

	p.store.Append(f.DeviceID, f.Timestamp, f.Readings)
	p.Stats.FramesProcessed.Add(1)
}

// ObserveForTest exposes the detector math for unit tests.
func ObserveForTest(values []float64) (lastZ float64, anomalies int) {
	var e ewma
	for _, v := range values {
		z, a := e.observe(v)
		lastZ = z
		if a {
			anomalies++
		}
	}
	return lastZ, anomalies
}
