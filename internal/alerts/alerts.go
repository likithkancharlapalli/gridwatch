// Package alerts turns raw anomaly signals into stable, deduplicated alerts
// with hysteresis: a series must look anomalous for K consecutive samples to
// fire, and healthy for M consecutive samples to resolve. This is what keeps
// a noisy sensor from paging a human 400 times a minute.
package alerts

import (
	"sync"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

// State is the lifecycle of one alert series.
type State uint8

const (
	Inactive State = iota
	Pending        // anomalous, but not yet for long enough to fire
	Firing
)

func (s State) String() string {
	switch s {
	case Pending:
		return "pending"
	case Firing:
		return "firing"
	default:
		return "inactive"
	}
}

// Alert is one externally visible alert.
type Alert struct {
	DeviceID   string           `json:"device_id"`
	Metric     telemetry.Metric `json:"-"`
	MetricName string           `json:"metric"`
	State      string           `json:"state"`
	Value      float64          `json:"value"`   // value that triggered the latest transition
	ZScore     float64          `json:"z_score"` // deviation at that point
	StartedAt  time.Time        `json:"started_at"`
	ResolvedAt *time.Time       `json:"resolved_at,omitempty"`
}

// Config tunes the hysteresis.
type Config struct {
	FireAfter    int // consecutive anomalous samples before Firing (default 5)
	ResolveAfter int // consecutive healthy samples before resolving (default 10)
	HistoryLimit int // resolved alerts retained for the API (default 100)
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.FireAfter <= 0 {
		out.FireAfter = 5
	}
	if out.ResolveAfter <= 0 {
		out.ResolveAfter = 10
	}
	if out.HistoryLimit <= 0 {
		out.HistoryLimit = 100
	}
	return out
}

type key struct {
	device string
	metric telemetry.Metric
}

type track struct {
	state     State
	anomalies int
	healthy   int
	alert     Alert
}

// Manager owns all alert state. It is safe for concurrent use; the pipeline
// calls Observe from worker goroutines and the API reads snapshots.
type Manager struct {
	cfg     Config
	mu      sync.Mutex
	tracks  map[key]*track
	history []Alert // resolved, newest last, bounded by HistoryLimit

	firedTotal    uint64
	resolvedTotal uint64
}

func NewManager(cfg Config) *Manager {
	return &Manager{cfg: cfg.withDefaults(), tracks: make(map[key]*track)}
}

// Observe feeds one sample's anomaly verdict into the state machine.
// It returns the new state so callers can log transitions.
func (m *Manager) Observe(deviceID string, metric telemetry.Metric, anomalous bool, value, z float64, ts time.Time) State {
	m.mu.Lock()
	defer m.mu.Unlock()

	k := key{deviceID, metric}
	t := m.tracks[k]
	if t == nil {
		if !anomalous {
			return Inactive // fast path: healthy series with no state
		}
		t = &track{}
		m.tracks[k] = t
	}

	if anomalous {
		t.anomalies++
		t.healthy = 0
		if t.state == Inactive {
			t.state = Pending
			t.alert = Alert{
				DeviceID: deviceID, Metric: metric, MetricName: metric.String(),
				Value: value, ZScore: z, StartedAt: ts,
			}
		}
		// Checked outside the transition above so FireAfter=1 fires on the
		// same sample that created the pending alert.
		if t.state == Pending && t.anomalies >= m.cfg.FireAfter {
			t.state = Firing
			t.alert.Value = value
			t.alert.ZScore = z
			m.firedTotal++
		}
	} else {
		t.healthy++
		t.anomalies = 0
		switch t.state {
		case Pending:
			// A pending alert that goes healthy is discarded immediately.
			delete(m.tracks, k)
			return Inactive
		case Firing:
			if t.healthy >= m.cfg.ResolveAfter {
				resolved := t.alert
				resolvedAt := ts
				resolved.ResolvedAt = &resolvedAt
				resolved.State = "resolved"
				m.history = append(m.history, resolved)
				if len(m.history) > m.cfg.HistoryLimit {
					m.history = m.history[len(m.history)-m.cfg.HistoryLimit:]
				}
				m.resolvedTotal++
				delete(m.tracks, k)
				return Inactive
			}
		}
	}
	return t.state
}

// Active returns all pending and firing alerts.
func (m *Manager) Active() []Alert {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Alert, 0, len(m.tracks))
	for _, t := range m.tracks {
		a := t.alert
		a.State = t.state.String()
		out = append(out, a)
	}
	return out
}

// History returns recently resolved alerts, newest last.
func (m *Manager) History() []Alert {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Alert, len(m.history))
	copy(out, m.history)
	return out
}

// Counters reports lifetime fired/resolved totals for the metrics endpoint.
func (m *Manager) Counters() (fired, resolved uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.firedTotal, m.resolvedTotal
}
