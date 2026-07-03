// Command simfleet simulates a fleet of energy devices streaming telemetry to
// a gridwatch node, with fault injection so alerts actually fire:
//
//	simfleet -addr localhost:7500 -devices 200 -hz 10 -fault-rate 0.02
//
// Each device runs realistic-ish baselines (battery voltage, temperature,
// state of charge, power) with Gaussian noise. At random intervals a device
// enters a fault episode — thermal runaway ramp, voltage sag, or a stuck
// sensor — long enough to trip gridwatch's hysteresis.
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/telemetry"
)

type faultKind int

const (
	faultNone faultKind = iota
	faultThermal
	faultVoltageSag
	faultStuckSensor
)

type device struct {
	id    string
	rng   *rand.Rand
	fault faultKind
	left  int // frames remaining in current fault episode

	voltage, temp, soc, power float64
}

func newDevice(id string, seed int64) *device {
	rng := rand.New(rand.NewSource(seed))
	return &device{
		id:      id,
		rng:     rng,
		voltage: 750 + rng.Float64()*20, // ~750-770 V pack
		temp:    25 + rng.Float64()*5,
		soc:     40 + rng.Float64()*50,
		power:   100 + rng.Float64()*400,
	}
}

func (d *device) step(faultRate float64) []telemetry.Reading {
	// Maybe start a fault episode.
	if d.fault == faultNone && d.rng.Float64() < faultRate {
		d.fault = faultKind(1 + d.rng.Intn(3))
		d.left = 80 + d.rng.Intn(120)
	}

	noise := func(scale float64) float64 { return d.rng.NormFloat64() * scale }

	voltage := d.voltage + noise(1.5)
	temp := d.temp + noise(0.3)
	soc := math.Max(0, math.Min(100, d.soc+noise(0.2)))
	power := d.power + noise(10)

	switch d.fault {
	case faultThermal:
		frac := 1 - float64(d.left)/200.0
		temp += 40 * frac // ramps toward +40C over the episode
	case faultVoltageSag:
		voltage -= 120 + noise(5)
	case faultStuckSensor:
		soc = 42.0 // frozen reading, zero variance
	}
	if d.fault != faultNone {
		d.left--
		if d.left <= 0 {
			d.fault = faultNone
		}
	}

	return []telemetry.Reading{
		{Metric: telemetry.Voltage, Value: voltage},
		{Metric: telemetry.TempC, Value: temp},
		{Metric: telemetry.StateOfCharge, Value: soc},
		{Metric: telemetry.PowerKW, Value: power},
	}
}

func run(ctx context.Context, addr string, d *device, hz int, faultRate float64, log *slog.Logger) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		log.Error("dial failed", "device", d.id, "err", err)
		return
	}
	defer conn.Close()

	interval := time.Second / time.Duration(hz)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var buf []byte
	var lenPrefix [2]byte
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		frame := telemetry.Frame{
			DeviceID:  d.id,
			Timestamp: time.Now(),
			Readings:  d.step(faultRate),
		}
		buf = buf[:0]
		buf, err = telemetry.AppendFrame(buf, &frame)
		if err != nil {
			log.Error("encode failed", "device", d.id, "err", err)
			return
		}
		binary.BigEndian.PutUint16(lenPrefix[:], uint16(len(buf)))
		if _, err := conn.Write(lenPrefix[:]); err != nil {
			return
		}
		if _, err := conn.Write(buf); err != nil {
			return
		}
	}
}

func main() {
	addr := flag.String("addr", "localhost:7500", "gridwatch ingest address")
	devices := flag.Int("devices", 100, "number of simulated devices")
	hz := flag.Int("hz", 10, "frames per second per device")
	faultRate := flag.Float64("fault-rate", 0.005, "per-frame probability a healthy device begins a fault episode")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("simulating fleet", "devices", *devices, "hz", *hz, "target", *addr)

	var wg sync.WaitGroup
	for i := 0; i < *devices; i++ {
		d := newDevice(fmt.Sprintf("megapack-%04d", i), int64(i)+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			run(ctx, *addr, d, *hz, *faultRate, log)
		}()
	}
	wg.Wait()
}
