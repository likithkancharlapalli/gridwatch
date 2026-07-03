// Package api exposes gridwatch's HTTP surface: fleet status, per-device
// series, alerts, and a Prometheus-style text metrics endpoint. Stdlib only.
package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"

	"github.com/likithkancharlapalli/gridwatch/internal/alerts"
	"github.com/likithkancharlapalli/gridwatch/internal/ingest"
	"github.com/likithkancharlapalli/gridwatch/internal/pipeline"
	"github.com/likithkancharlapalli/gridwatch/internal/store"
	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

type Server struct {
	store    *store.Store
	alerts   *alerts.Manager
	pipe     *pipeline.Pipeline
	ingestSt *ingest.Stats
}

func NewServer(st *store.Store, am *alerts.Manager, p *pipeline.Pipeline, ist *ingest.Stats) *Server {
	return &Server{store: st, alerts: am, pipe: p, ingestSt: ist}
}

// Handler returns the routed HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /api/fleet", s.handleFleet)
	mux.HandleFunc("GET /api/devices/{id}/{metric}", s.handleSeries)
	mux.HandleFunc("GET /api/alerts", s.handleAlerts)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleFleet(w http.ResponseWriter, _ *http.Request) {
	devices := s.store.Devices()
	sort.Slice(devices, func(i, j int) bool { return devices[i].DeviceID < devices[j].DeviceID })
	writeJSON(w, map[string]any{"count": len(devices), "devices": devices})
}

func (s *Server) handleSeries(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	metricName := r.PathValue("metric")

	var metric telemetry.Metric
	found := false
	for _, m := range telemetry.Metrics() {
		if m.String() == metricName {
			metric, found = m, true
			break
		}
	}
	if !found {
		http.Error(w, fmt.Sprintf("unknown metric %q", metricName), http.StatusNotFound)
		return
	}

	n := 100
	if raw := r.URL.Query().Get("n"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 1024 {
			http.Error(w, "n must be an integer in [1,1024]", http.StatusBadRequest)
			return
		}
		n = parsed
	}

	points := s.store.Recent(id, metric, n)
	if points == nil {
		http.Error(w, fmt.Sprintf("unknown device %q", id), http.StatusNotFound)
		return
	}
	writeJSON(w, map[string]any{"device_id": id, "metric": metricName, "points": points})
}

func (s *Server) handleAlerts(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]any{
		"active":  s.alerts.Active(),
		"history": s.alerts.History(),
	})
}

// handleMetrics emits Prometheus text exposition format, hand-rolled to keep
// the dependency count at zero.
func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	fired, resolved := s.alerts.Counters()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	write := func(name, help string, value uint64) {
		fmt.Fprintf(w, "# HELP gridwatch_%s %s\n# TYPE gridwatch_%s counter\ngridwatch_%s %d\n",
			name, help, name, name, value)
	}
	write("frames_processed_total", "Frames fully processed by the pipeline", s.pipe.Stats.FramesProcessed.Load())
	write("readings_scored_total", "Individual readings run through anomaly detection", s.pipe.Stats.ReadingsScored.Load())
	write("anomalies_total", "Readings scored as anomalous", s.pipe.Stats.AnomaliesSeen.Load())
	write("frames_dropped_total", "Frames dropped due to pipeline backpressure", s.pipe.Stats.FramesDropped.Load())
	write("frames_decoded_total", "Frames decoded off device connections", s.ingestSt.FramesDecoded.Load())
	write("decode_errors_total", "Malformed frames or protocol violations", s.ingestSt.DecodeErrors.Load())
	write("connections_opened_total", "Device connections accepted", s.ingestSt.ConnectionsOpened.Load())
	write("alerts_fired_total", "Alerts that reached the firing state", fired)
	write("alerts_resolved_total", "Alerts that resolved after hysteresis", resolved)
	fmt.Fprintf(w, "# HELP gridwatch_connections_active Currently open device connections\n"+
		"# TYPE gridwatch_connections_active gauge\ngridwatch_connections_active %d\n",
		s.ingestSt.ConnectionsActive.Load())
}
