package state

import (
	"testing"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/decoder"
)

func floatPtr(v float64) *float64 { return &v }
func strPtr(v string) *string     { return &v }

func TestHubMergeAndFormatCSV(t *testing.T) {
	hub := NewHub(0, false)
	vin := "5YJ3E1EA1NF000001"
	ts := time.UnixMilli(1764846000000).UTC()

	ch, unsub, initial := hub.Subscribe(vin)
	defer unsub()
	if initial != nil {
		t.Fatalf("expected nil initial snapshot, got %+v", initial)
	}

	// Batch 1: location + gear + speed
	hub.Apply(decoder.TelemetryUpdate{
		VIN:        vin,
		Timestamp:  ts,
		Speed:      floatPtr(62.4),
		Latitude:   floatPtr(-33.8688),
		Longitude:  floatPtr(151.2093),
		Heading:    floatPtr(185.2),
		ShiftState: strPtr("D"),
	})
	<-ch

	// Batch 2: odometer + battery + pack voltage/current (should preserve batch 1 fields)
	ts2 := time.UnixMilli(1764846001000).UTC()
	hub.Apply(decoder.TelemetryUpdate{
		VIN:          vin,
		Timestamp:    ts2,
		Odometer:     floatPtr(12345.67),
		BatteryLevel: floatPtr(78.4),
		RatedRange:   floatPtr(245.5),
		EstRange:     floatPtr(230.1),
		PackVoltage:  floatPtr(380.0),
		PackCurrent:  floatPtr(50.0), // 19.0 kW
	})

	snap := <-ch
	got := snap.FormatCSV(DefaultColumns)
	want := "1764846001000,62,12345.67,78,,185,-33.868800,151.209300,19,D,245.5,230.1,185"
	if got != want {
		t.Fatalf("FormatCSV() =\n  %s\nwant:\n  %s", got, want)
	}
}

func TestPowerInvertOption(t *testing.T) {
	hub := NewHub(0, true)
	vin := "TESTVIN"
	ch, unsub, _ := hub.Subscribe(vin)
	defer unsub()

	hub.Apply(decoder.TelemetryUpdate{
		VIN:         vin,
		Timestamp:   time.UnixMilli(1764846000000).UTC(),
		PackVoltage: floatPtr(400.0),
		PackCurrent: floatPtr(25.0),
	})

	snap := <-ch
	kw, ok := snap.PowerKW()
	if !ok || kw != -10.0 {
		t.Fatalf("PowerKW() = (%v, %v), want (-10, true)", kw, ok)
	}
}
