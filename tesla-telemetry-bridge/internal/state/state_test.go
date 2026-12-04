package state

import (
	"path/filepath"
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

	// Batch 2: odometer + battery + pack voltage/current (negative PackCurrent = discharging = +19 kW)
	ts2 := time.UnixMilli(1764846001000).UTC()
	hub.Apply(decoder.TelemetryUpdate{
		VIN:          vin,
		Timestamp:    ts2,
		Odometer:     floatPtr(12345.67),
		BatteryLevel: floatPtr(78.4),
		RatedRange:   floatPtr(245.5),
		EstRange:     floatPtr(230.1),
		PackVoltage:  floatPtr(380.0),
		PackCurrent:  floatPtr(-50.0), // Tesla BMS discharging -> +19.0 kW in TeslaMate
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
	if !ok || kw != 10.0 {
		t.Fatalf("PowerKW() = (%v, %v), want (10, true)", kw, ok)
	}
}

func TestPersistenceAndSleepGrace(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	vin := "LRW3E7FA9PC123456"
	now := time.Now().UTC()

	h1 := NewHubWithOptions(Options{
		StateFile:        statePath,
		SleepGracePeriod: 60 * time.Second,
	})
	h1.Apply(decoder.TelemetryUpdate{
		VIN:          vin,
		Timestamp:    now,
		BatteryLevel: floatPtr(80),
		ShiftState:   strPtr("P"),
		VehicleName:  strPtr("My Model 3"),
	})

	snap, ok := h1.GetVehicle(vin)
	if !ok {
		t.Fatal("vehicle missing after Apply")
	}
	if st := snap.EffectiveState(now, 60*time.Second); st != "online" {
		t.Fatalf("expected online, got %s", st)
	}

	// Disconnect event -> stays online within grace period, flips asleep after grace period.
	h1.ApplyConnectivity(decoder.ConnectivityUpdate{
		VIN:       vin,
		Connected: false,
		Timestamp: now,
	})
	snap, _ = h1.GetVehicle(vin)
	if st := snap.EffectiveState(now.Add(30*time.Second), 60*time.Second); st != "online" {
		t.Fatalf("expected online within grace period, got %s", st)
	}
	if st := snap.EffectiveState(now.Add(65*time.Second), 60*time.Second); st != "asleep" {
		t.Fatalf("expected asleep after grace period, got %s", st)
	}

	if err := h1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reload into a fresh Hub and verify deterministic ID + fields persisted.
	h2 := NewHubWithOptions(Options{
		StateFile:        statePath,
		SleepGracePeriod: 60 * time.Second,
	})
	defer func() { _ = h2.Close() }()
	restored, ok := h2.GetVehicle(vin)
	if !ok {
		t.Fatal("restored vehicle missing")
	}
	if restored.ID != snap.ID {
		t.Fatalf("ID mismatch: got %d want %d", restored.ID, snap.ID)
	}
	if restored.DisplayName() != "My Model 3" {
		t.Fatalf("DisplayName = %q, want My Model 3", restored.DisplayName())
	}
}
