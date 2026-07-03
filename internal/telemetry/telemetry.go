// Package telemetry defines gridwatch's binary wire protocol.
//
// Devices stream length-prefixed frames over TCP. The format is deliberately
// fixed-layout and allocation-light so a busy ingest node can decode millions
// of frames per second without pressuring the garbage collector:
//
//	uint16  payload length (big endian, excludes itself)
//	payload:
//	  uint8   protocol version (currently 1)
//	  uint8   device ID length n (1..64)
//	  n bytes device ID (ASCII)
//	  int64   timestamp, unix nanoseconds (big endian)
//	  uint8   reading count m (1..16)
//	  m times:
//	    uint8   metric ID
//	    uint64  IEEE-754 bits of float64 value (big endian)
package telemetry

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

const (
	Version = 1

	MaxDeviceID = 64
	MaxReadings = 16

	// MaxPayload is the largest legal payload: header + max device ID + readings.
	MaxPayload = 1 + 1 + MaxDeviceID + 8 + 1 + MaxReadings*9
)

// Metric identifies one measured quantity on an energy device.
type Metric uint8

const (
	Voltage       Metric = iota // volts
	Current                     // amps
	TempC                       // degrees Celsius
	StateOfCharge               // percent
	PowerKW                     // kilowatts
	metricCount
)

// NumMetrics is the number of known metrics (for sizing per-metric arrays).
const NumMetrics = int(metricCount)

var metricNames = [...]string{"voltage", "current", "temp_c", "soc", "power_kw"}

func (m Metric) String() string {
	if int(m) < len(metricNames) {
		return metricNames[m]
	}
	return fmt.Sprintf("metric(%d)", uint8(m))
}

// Valid reports whether m is a known metric.
func (m Metric) Valid() bool { return m < metricCount }

// Metrics returns all known metrics, for iteration.
func Metrics() []Metric {
	all := make([]Metric, metricCount)
	for i := range all {
		all[i] = Metric(i)
	}
	return all
}

// Reading is a single metric sample.
type Reading struct {
	Metric Metric
	Value  float64
}

// Frame is one decoded telemetry message from a device.
type Frame struct {
	DeviceID  string
	Timestamp time.Time
	Readings  []Reading
}

var (
	ErrShortPayload  = errors.New("telemetry: payload truncated")
	ErrBadVersion    = errors.New("telemetry: unsupported protocol version")
	ErrBadDeviceID   = errors.New("telemetry: device id length out of range")
	ErrBadReadings   = errors.New("telemetry: reading count out of range")
	ErrUnknownMetric = errors.New("telemetry: unknown metric id")
	ErrTrailingBytes = errors.New("telemetry: trailing bytes after readings")
)

// AppendFrame encodes f (payload only, no length prefix) onto dst and returns
// the extended slice. It is the inverse of DecodePayload.
func AppendFrame(dst []byte, f *Frame) ([]byte, error) {
	if len(f.DeviceID) == 0 || len(f.DeviceID) > MaxDeviceID {
		return dst, ErrBadDeviceID
	}
	if len(f.Readings) == 0 || len(f.Readings) > MaxReadings {
		return dst, ErrBadReadings
	}
	dst = append(dst, Version, byte(len(f.DeviceID)))
	dst = append(dst, f.DeviceID...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(f.Timestamp.UnixNano()))
	dst = append(dst, byte(len(f.Readings)))
	for _, r := range f.Readings {
		if !r.Metric.Valid() {
			return dst, ErrUnknownMetric
		}
		dst = append(dst, byte(r.Metric))
		dst = binary.BigEndian.AppendUint64(dst, math.Float64bits(r.Value))
	}
	return dst, nil
}

// DecodePayload parses one payload into f, reusing f.Readings capacity when
// possible so a decode loop is allocation-free after warmup.
func DecodePayload(payload []byte, f *Frame) error {
	if len(payload) < 2 {
		return ErrShortPayload
	}
	if payload[0] != Version {
		return ErrBadVersion
	}
	idLen := int(payload[1])
	if idLen == 0 || idLen > MaxDeviceID {
		return ErrBadDeviceID
	}
	rest := payload[2:]
	if len(rest) < idLen+8+1 {
		return ErrShortPayload
	}
	f.DeviceID = string(rest[:idLen])
	rest = rest[idLen:]

	nanos := int64(binary.BigEndian.Uint64(rest[:8]))
	f.Timestamp = time.Unix(0, nanos)
	rest = rest[8:]

	count := int(rest[0])
	rest = rest[1:]
	if count == 0 || count > MaxReadings {
		return ErrBadReadings
	}
	if len(rest) < count*9 {
		return ErrShortPayload
	}
	if len(rest) > count*9 {
		return ErrTrailingBytes
	}

	f.Readings = f.Readings[:0]
	for i := 0; i < count; i++ {
		m := Metric(rest[0])
		if !m.Valid() {
			return ErrUnknownMetric
		}
		bits := binary.BigEndian.Uint64(rest[1:9])
		f.Readings = append(f.Readings, Reading{Metric: m, Value: math.Float64frombits(bits)})
		rest = rest[9:]
	}
	return nil
}
