package alerts

import (
	"testing"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

var t0 = time.Unix(1000, 0)

func observeN(m *Manager, anomalous bool, n int) State {
	var s State
	for i := 0; i < n; i++ {
		s = m.Observe("dev", telemetry.TempC, anomalous, 99, 5, t0)
	}
	return s
}

func TestFiresOnlyAfterConsecutiveAnomalies(t *testing.T) {
	m := NewManager(Config{FireAfter: 3, ResolveAfter: 2})

	if s := observeN(m, true, 2); s != Pending {
		t.Fatalf("after 2 anomalies state = %v, want Pending", s)
	}
	if s := observeN(m, true, 1); s != Firing {
		t.Fatalf("after 3 anomalies state = %v, want Firing", s)
	}
	if fired, _ := m.Counters(); fired != 1 {
		t.Errorf("fired counter = %d, want 1", fired)
	}
}

func TestPendingDiscardedByOneHealthySample(t *testing.T) {
	m := NewManager(Config{FireAfter: 3, ResolveAfter: 2})
	observeN(m, true, 2) // pending
	if s := observeN(m, false, 1); s != Inactive {
		t.Fatalf("state = %v, want Inactive", s)
	}
	if got := len(m.Active()); got != 0 {
		t.Errorf("active alerts = %d, want 0", got)
	}
	if _, resolved := m.Counters(); resolved != 0 {
		t.Errorf("a discarded pending alert must not count as resolved")
	}
}

func TestFiringResolvesAfterHysteresis(t *testing.T) {
	m := NewManager(Config{FireAfter: 2, ResolveAfter: 3})
	observeN(m, true, 2) // firing

	if s := observeN(m, false, 2); s != Firing {
		t.Fatalf("still within hysteresis: state = %v, want Firing", s)
	}
	if s := observeN(m, false, 1); s != Inactive {
		t.Fatalf("after hysteresis: state = %v, want Inactive", s)
	}

	history := m.History()
	if len(history) != 1 {
		t.Fatalf("history len = %d, want 1", len(history))
	}
	if history[0].State != "resolved" || history[0].ResolvedAt == nil {
		t.Errorf("history entry = %+v, want resolved with timestamp", history[0])
	}
}

func TestAnomalyResetBreaksStreak(t *testing.T) {
	m := NewManager(Config{FireAfter: 3, ResolveAfter: 2})
	observeN(m, true, 2)
	observeN(m, false, 1) // discards pending
	if s := observeN(m, true, 2); s != Pending {
		t.Fatalf("streak should restart: state = %v, want Pending", s)
	}
}

func TestSeparateSeriesAreIndependent(t *testing.T) {
	m := NewManager(Config{FireAfter: 1, ResolveAfter: 1})
	m.Observe("a", telemetry.TempC, true, 99, 5, t0)
	m.Observe("b", telemetry.Voltage, true, 500, 6, t0)

	active := m.Active()
	if len(active) != 2 {
		t.Fatalf("active = %d, want 2 independent alerts", len(active))
	}
}

func TestHistoryIsBounded(t *testing.T) {
	m := NewManager(Config{FireAfter: 1, ResolveAfter: 1, HistoryLimit: 3})
	for i := 0; i < 10; i++ {
		m.Observe("dev", telemetry.TempC, true, 99, 5, t0)  // fire
		m.Observe("dev", telemetry.TempC, false, 20, 0, t0) // resolve
	}
	if got := len(m.History()); got != 3 {
		t.Errorf("history = %d entries, want bounded at 3", got)
	}
}
