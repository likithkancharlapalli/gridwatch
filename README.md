# gridwatch

A **fleet telemetry & diagnostics engine** for industrial energy devices, written in
**Go with zero third-party dependencies**. Devices stream binary telemetry over TCP;
gridwatch ingests it concurrently, scores every reading with streaming anomaly
detection, raises deduplicated alerts with hysteresis, and serves fleet state over
an HTTP API with Prometheus-style metrics.

Think: hundreds of battery packs and chargers phoning home 20 times a second, and a
single node that answers *"which units are misbehaving right now, and how?"*

```
150 simulated devices @ 20 Hz  →  35.5k frames / 12s, 0 drops, 154 alerts fired
frame decode                       17 ns/op    (1 alloc — the device-ID string)
pipeline (score 4 readings+store)  291 ns/op   (0 allocs)   ≈ 3.4M frames/sec
```
*Apple M-series, Go 1.26; reproduce with `go test -bench=. -benchmem ./...` and the simulator below.*

## Architecture

```
devices ──TCP──▶ ingest ──bounded chans──▶ pipeline workers ──▶ store (ring buffers)
                 1 goroutine/conn          hash(device)→shard      │
                 decode & validate         EWMA anomaly scoring    ├─▶ HTTP API
                                           alert state machine ◀──┘   /api/fleet
                                                                       /api/devices/{id}/{metric}
                                                                       /api/alerts   /metrics
```

The design leans on four decisions:

**1. Sharding is the synchronization.** Frames route to a worker by
`hash(deviceID)`, so every device is processed by exactly one goroutine. Detector
state needs no locks at all — only the store (read by the API) takes a sharded
`RWMutex`, and the alert manager a single small one. `go test -race` runs clean
over end-to-end TCP tests.

**2. Backpressure drops, never blocks.** Ingest submits to bounded channels
non-blockingly; under overload frames are counted (`frames_dropped_total`) and
shed. For live diagnostics, fresh data beats complete data — and a slow consumer
can never wedge the accept loop.

**3. Robust anomaly detection.** Each series gets an exponentially weighted
mean/variance (a decayed Welford). The subtle failure mode of a naive EWMA is
*contamination*: during a sustained fault the variance balloons to absorb the
outliers, z-scores collapse, and consecutive-sample alerting never fires. gridwatch
freezes the baseline while samples are anomalous, and re-anchors only after a long
streak (a genuine regime change, not a fault). Warmup suppression stops new series
from alerting on their first samples; a variance floor stops flat series from
alerting on noise.

**4. Alerts have hysteresis.** A series must be anomalous for K consecutive samples
to fire and healthy for M to resolve, so a flapping sensor becomes one alert, not
four hundred pages. The state machine (Inactive → Pending → Firing → resolved
history) is fully unit-tested, including the K=1 edge.

## Wire protocol

Length-prefixed binary frames, fixed layout, decoded with zero heap allocations
except the device-ID string:

```
uint16  payload length
uint8   version | uint8 id-len | id | int64 unix-nanos | uint8 count | count × (uint8 metric, float64 value)
```

Malformed or oversized frames close the connection — a misbehaving device cannot
wedge an ingest node.

## Run it

```bash
go run ./cmd/gridwatch -ingest :7500 -http :8080
# elsewhere: simulate a fleet with fault injection
go run ./cmd/simfleet -addr localhost:7500 -devices 200 -hz 20 -fault-rate 0.01
```

The simulator gives each device realistic baselines (pack voltage, temperature,
state of charge, power) and randomly injects three fault archetypes long enough to
trip hysteresis: **thermal runaway ramps**, **voltage sags**, and **stuck sensors**
(a frozen reading — caught because its variance collapses relative to baseline).

Then:

```bash
curl localhost:8080/api/fleet                            # every device + latest readings
curl localhost:8080/api/devices/megapack-0007/temp_c     # recent series, oldest first
curl localhost:8080/api/alerts                           # firing/pending + resolved history
curl localhost:8080/metrics                              # Prometheus text format
```

## Testing

```bash
go test -race ./...        # 30 tests, including end-to-end over real TCP sockets
go test -bench=. -benchmem -run=NONE ./internal/telemetry ./internal/pipeline
```

- Protocol: round-trip, six malformed-input classes, buffer-reuse guarantee
- Detector: stable series stay quiet, warmup verdict suppression, sustained-shift detection
- Alerts: fire/resolve hysteresis, pending discard, streak reset, bounded history, K=1 edge
- Store: ring overwrite semantics, unknown-device handling, concurrent readers/writers
- Ingest: multi-connection decode over real TCP, malformed/oversized frame rejection, graceful shutdown
- API: fleet/series/alerts happy paths, 400/404 error paths, metrics exposition

CI runs gofmt, vet, the race suite, and benchmark smoke on every push.

## Deliberate limitations

Single-node and in-memory by design — the interesting problems here are the
concurrency model, protocol, and detection quality. The obvious next steps, in
order: persistence via a write-ahead segment log, per-metric detection profiles
(SoC should tolerate drift; voltage should not), an operator WebSocket feed, and
horizontal sharding of devices across nodes behind a consistent-hash router.
