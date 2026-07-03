package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/alerts"
	"github.com/likithkancharlapalli/gridwatch/internal/ingest"
	"github.com/likithkancharlapalli/gridwatch/internal/pipeline"
	"github.com/likithkancharlapalli/gridwatch/internal/store"
	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

func testServer() (*Server, *store.Store, *alerts.Manager) {
	st := store.New(4, 64)
	am := alerts.NewManager(alerts.Config{FireAfter: 1, ResolveAfter: 1})
	p := pipeline.New(st, am, 16)
	return NewServer(st, am, p, &ingest.Stats{}), st, am
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHealthz(t *testing.T) {
	s, _, _ := testServer()
	rec := get(t, s.Handler(), "/healthz")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestFleetAndSeries(t *testing.T) {
	s, st, _ := testServer()
	st.Append("megapack-1", time.Unix(100, 0), []telemetry.Reading{
		{Metric: telemetry.Voltage, Value: 751},
		{Metric: telemetry.TempC, Value: 26},
	})

	rec := get(t, s.Handler(), "/api/fleet")
	if rec.Code != http.StatusOK {
		t.Fatalf("fleet status = %d", rec.Code)
	}
	var fleet struct {
		Count   int `json:"count"`
		Devices []struct {
			DeviceID string             `json:"device_id"`
			Latest   map[string]float64 `json:"latest"`
		} `json:"devices"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &fleet); err != nil {
		t.Fatal(err)
	}
	if fleet.Count != 1 || fleet.Devices[0].Latest["voltage"] != 751 {
		t.Errorf("fleet = %+v", fleet)
	}

	rec = get(t, s.Handler(), "/api/devices/megapack-1/voltage?n=10")
	if rec.Code != http.StatusOK {
		t.Fatalf("series status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var series struct {
		Points []store.Point `json:"points"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &series); err != nil {
		t.Fatal(err)
	}
	if len(series.Points) != 1 || series.Points[0].Value != 751 {
		t.Errorf("series = %+v", series)
	}
}

func TestSeriesErrors(t *testing.T) {
	s, st, _ := testServer()
	st.Append("known", time.Unix(1, 0), []telemetry.Reading{{Metric: telemetry.Voltage, Value: 1}})

	if rec := get(t, s.Handler(), "/api/devices/ghost/voltage"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown device status = %d, want 404", rec.Code)
	}
	if rec := get(t, s.Handler(), "/api/devices/known/flux_capacitor"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown metric status = %d, want 404", rec.Code)
	}
	if rec := get(t, s.Handler(), "/api/devices/known/voltage?n=99999"); rec.Code != http.StatusBadRequest {
		t.Errorf("bad n status = %d, want 400", rec.Code)
	}
}

func TestAlertsEndpoint(t *testing.T) {
	s, _, am := testServer()
	am.Observe("megapack-9", telemetry.TempC, true, 95, 6.5, time.Unix(500, 0))

	rec := get(t, s.Handler(), "/api/alerts")
	var body struct {
		Active []alerts.Alert `json:"active"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Active) != 1 || body.Active[0].DeviceID != "megapack-9" {
		t.Errorf("active alerts = %+v", body.Active)
	}
}

func TestMetricsExposition(t *testing.T) {
	s, _, _ := testServer()
	rec := get(t, s.Handler(), "/metrics")
	text := rec.Body.String()
	for _, want := range []string{
		"gridwatch_frames_processed_total",
		"gridwatch_alerts_fired_total",
		"gridwatch_connections_active",
		"# TYPE gridwatch_frames_dropped_total counter",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}
