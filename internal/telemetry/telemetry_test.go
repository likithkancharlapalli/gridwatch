package telemetry

import (
	"testing"
	"time"
)

func sampleFrame() Frame {
	return Frame{
		DeviceID:  "megapack-0001",
		Timestamp: time.Unix(0, 1_700_000_000_000_000_000),
		Readings: []Reading{
			{Metric: Voltage, Value: 762.5},
			{Metric: TempC, Value: 31.25},
			{Metric: StateOfCharge, Value: 84.0},
		},
	}
}

func TestRoundTrip(t *testing.T) {
	in := sampleFrame()
	payload, err := AppendFrame(nil, &in)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	var out Frame
	if err := DecodePayload(payload, &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.DeviceID != in.DeviceID {
		t.Errorf("device id = %q, want %q", out.DeviceID, in.DeviceID)
	}
	if !out.Timestamp.Equal(in.Timestamp) {
		t.Errorf("timestamp = %v, want %v", out.Timestamp, in.Timestamp)
	}
	if len(out.Readings) != len(in.Readings) {
		t.Fatalf("readings = %d, want %d", len(out.Readings), len(in.Readings))
	}
	for i := range in.Readings {
		if out.Readings[i] != in.Readings[i] {
			t.Errorf("reading %d = %+v, want %+v", i, out.Readings[i], in.Readings[i])
		}
	}
}

func TestDecodeRejectsMalformedInput(t *testing.T) {
	valid, err := AppendFrame(nil, &Frame{
		DeviceID:  "d",
		Timestamp: time.Now(),
		Readings:  []Reading{{Metric: Voltage, Value: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{"empty", nil, ErrShortPayload},
		{"bad version", append([]byte{99}, valid[1:]...), ErrBadVersion},
		{"zero id length", []byte{Version, 0, 0}, ErrBadDeviceID},
		{"truncated after id", valid[:4], ErrShortPayload},
		{"truncated readings", valid[:len(valid)-3], ErrShortPayload},
		{"trailing bytes", append(append([]byte{}, valid...), 0xFF), ErrTrailingBytes},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var f Frame
			if err := DecodePayload(tc.payload, &f); err != tc.wantErr {
				t.Errorf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDecodeRejectsUnknownMetric(t *testing.T) {
	f := sampleFrame()
	payload, _ := AppendFrame(nil, &f)
	// Metric ID of the first reading lives right after id + timestamp + count.
	idx := 2 + len(f.DeviceID) + 8 + 1
	payload[idx] = 200
	var out Frame
	if err := DecodePayload(payload, &out); err != ErrUnknownMetric {
		t.Errorf("err = %v, want ErrUnknownMetric", err)
	}
}

func TestEncodeRejectsInvalidFrames(t *testing.T) {
	if _, err := AppendFrame(nil, &Frame{DeviceID: "", Readings: []Reading{{Metric: Voltage}}}); err != ErrBadDeviceID {
		t.Errorf("empty id: err = %v", err)
	}
	if _, err := AppendFrame(nil, &Frame{DeviceID: "d"}); err != ErrBadReadings {
		t.Errorf("no readings: err = %v", err)
	}
}

func TestDecodeReusesReadingsCapacity(t *testing.T) {
	payload, _ := AppendFrame(nil, &Frame{
		DeviceID:  "d",
		Timestamp: time.Now(),
		Readings:  []Reading{{Metric: Voltage, Value: 1}},
	})
	f := Frame{Readings: make([]Reading, 0, MaxReadings)}
	base := &f.Readings[:1][0]
	if err := DecodePayload(payload, &f); err != nil {
		t.Fatal(err)
	}
	if &f.Readings[0] != base {
		t.Error("decode reallocated readings despite sufficient capacity")
	}
}

func BenchmarkDecode(b *testing.B) {
	in := sampleFrame()
	payload, _ := AppendFrame(nil, &in)
	f := Frame{Readings: make([]Reading, 0, MaxReadings)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := DecodePayload(payload, &f); err != nil {
			b.Fatal(err)
		}
	}
}
