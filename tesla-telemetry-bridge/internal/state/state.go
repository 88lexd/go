package state

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/decoder"
)

// DefaultColumns is the default column set requested by TeslaMate's TeslaApi.Stream.
var DefaultColumns = []string{
	"speed",
	"odometer",
	"soc",
	"elevation",
	"est_heading",
	"est_lat",
	"est_lng",
	"power",
	"shift_state",
	"range",
	"est_range",
	"heading",
}

// VehicleID returns a deterministic positive integer ID derived from a VIN so
// TeslaMate's database keeps the same vehicle_id across bridge restarts.
func VehicleID(vin string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.ToUpper(strings.TrimSpace(vin))))
	// Keep within safe 50-bit positive integer range (>= 1_000_000_000).
	return int64(h.Sum64()&((1<<50)-1)) + 1_000_000_000
}

// VehicleSnapshot stores the latest merged telemetry state for a single VIN.
type VehicleSnapshot struct {
	ID             int64     `json:"id"`
	VIN            string    `json:"vin"`
	UpdatedAt      time.Time `json:"updated_at"`
	Connected      bool      `json:"connected"`
	DisconnectedAt time.Time `json:"disconnected_at,omitempty"`

	// Drive & location
	Speed       *float64 `json:"speed,omitempty"`
	Odometer    *float64 `json:"odometer,omitempty"`
	Latitude    *float64 `json:"latitude,omitempty"`
	Longitude   *float64 `json:"longitude,omitempty"`
	Heading     *float64 `json:"heading,omitempty"`
	ShiftState  *string  `json:"shift_state,omitempty"`
	PackVoltage *float64 `json:"pack_voltage,omitempty"`
	PackCurrent *float64 `json:"pack_current,omitempty"`

	// Battery & range
	BatteryLevel   *float64 `json:"battery_level,omitempty"`
	Soc            *float64 `json:"soc,omitempty"`
	RatedRange     *float64 `json:"rated_range,omitempty"`
	IdealRange     *float64 `json:"ideal_range,omitempty"`
	EstRange       *float64 `json:"est_range,omitempty"`
	ChargeLimitSoc *float64 `json:"charge_limit_soc,omitempty"`

	// Charging
	ChargingState           *string  `json:"charging_state,omitempty"`
	ACChargingPower         *float64 `json:"ac_charging_power,omitempty"`
	DCChargingPower         *float64 `json:"dc_charging_power,omitempty"`
	ACChargingEnergyIn      *float64 `json:"ac_charging_energy_in,omitempty"`
	DCChargingEnergyIn      *float64 `json:"dc_charging_energy_in,omitempty"`
	ChargerVoltage          *float64 `json:"charger_voltage,omitempty"`
	ChargeAmps              *float64 `json:"charge_amps,omitempty"`
	ChargerPhases           *int32   `json:"charger_phases,omitempty"`
	ChargeCurrentRequest    *float64 `json:"charge_current_request,omitempty"`
	ChargeCurrentRequestMax *float64 `json:"charge_current_request_max,omitempty"`
	FastChargerPresent      *bool    `json:"fast_charger_present,omitempty"`
	FastChargerType         *string  `json:"fast_charger_type,omitempty"`
	TimeToFullCharge        *float64 `json:"time_to_full_charge,omitempty"`
	ChargePortDoorOpen      *bool    `json:"charge_port_door_open,omitempty"`
	ChargePortLatch         *string  `json:"charge_port_latch,omitempty"`
	BatteryHeaterOn         *bool    `json:"battery_heater_on,omitempty"`

	// Climate
	InsideTemp             *float64 `json:"inside_temp,omitempty"`
	OutsideTemp            *float64 `json:"outside_temp,omitempty"`
	IsClimateOn            *bool    `json:"is_climate_on,omitempty"`
	DriverTempSetting      *float64 `json:"driver_temp_setting,omitempty"`
	PassengerTempSetting   *float64 `json:"passenger_temp_setting,omitempty"`
	PreconditioningEnabled *bool    `json:"preconditioning_enabled,omitempty"`

	// Vehicle state, doors/windows, TPMS, software
	Locked                *bool                  `json:"locked,omitempty"`
	SentryMode            *bool                  `json:"sentry_mode,omitempty"`
	Doors                 *decoder.DoorsSnapshot `json:"doors,omitempty"`
	FdWindowOpen          *bool                  `json:"fd_window_open,omitempty"`
	FpWindowOpen          *bool                  `json:"fp_window_open,omitempty"`
	RdWindowOpen          *bool                  `json:"rd_window_open,omitempty"`
	RpWindowOpen          *bool                  `json:"rp_window_open,omitempty"`
	TpmsPressureFl        *float64               `json:"tpms_pressure_fl,omitempty"`
	TpmsPressureFr        *float64               `json:"tpms_pressure_fr,omitempty"`
	TpmsPressureRl        *float64               `json:"tpms_pressure_rl,omitempty"`
	TpmsPressureRr        *float64               `json:"tpms_pressure_rr,omitempty"`
	VehicleName           *string                `json:"vehicle_name,omitempty"`
	CarVersion            *string                `json:"car_version,omitempty"`
	SoftwareUpdateVersion *string                `json:"software_update_version,omitempty"`

	// Vehicle config
	CarType       *string `json:"car_type,omitempty"`
	TrimBadging   *string `json:"trim_badging,omitempty"`
	ExteriorColor *string `json:"exterior_color,omitempty"`
	WheelType     *string `json:"wheel_type,omitempty"`

	invertPackCurrent bool
}

// Clone returns a deep copy of the snapshot so callers can read safely.
func (s VehicleSnapshot) Clone() VehicleSnapshot {
	var doors *decoder.DoorsSnapshot
	if s.Doors != nil {
		d := *s.Doors
		doors = &d
	}
	return VehicleSnapshot{
		ID:                      s.ID,
		VIN:                     s.VIN,
		UpdatedAt:               s.UpdatedAt,
		Connected:               s.Connected,
		DisconnectedAt:          s.DisconnectedAt,
		Speed:                   cloneFloat(s.Speed),
		Odometer:                cloneFloat(s.Odometer),
		Latitude:                cloneFloat(s.Latitude),
		Longitude:               cloneFloat(s.Longitude),
		Heading:                 cloneFloat(s.Heading),
		ShiftState:              cloneString(s.ShiftState),
		PackVoltage:             cloneFloat(s.PackVoltage),
		PackCurrent:             cloneFloat(s.PackCurrent),
		BatteryLevel:            cloneFloat(s.BatteryLevel),
		Soc:                     cloneFloat(s.Soc),
		RatedRange:              cloneFloat(s.RatedRange),
		IdealRange:              cloneFloat(s.IdealRange),
		EstRange:                cloneFloat(s.EstRange),
		ChargeLimitSoc:          cloneFloat(s.ChargeLimitSoc),
		ChargingState:           cloneString(s.ChargingState),
		ACChargingPower:         cloneFloat(s.ACChargingPower),
		DCChargingPower:         cloneFloat(s.DCChargingPower),
		ACChargingEnergyIn:      cloneFloat(s.ACChargingEnergyIn),
		DCChargingEnergyIn:      cloneFloat(s.DCChargingEnergyIn),
		ChargerVoltage:          cloneFloat(s.ChargerVoltage),
		ChargeAmps:              cloneFloat(s.ChargeAmps),
		ChargerPhases:           cloneInt32(s.ChargerPhases),
		ChargeCurrentRequest:    cloneFloat(s.ChargeCurrentRequest),
		ChargeCurrentRequestMax: cloneFloat(s.ChargeCurrentRequestMax),
		FastChargerPresent:      cloneBool(s.FastChargerPresent),
		FastChargerType:         cloneString(s.FastChargerType),
		TimeToFullCharge:        cloneFloat(s.TimeToFullCharge),
		ChargePortDoorOpen:      cloneBool(s.ChargePortDoorOpen),
		ChargePortLatch:         cloneString(s.ChargePortLatch),
		BatteryHeaterOn:         cloneBool(s.BatteryHeaterOn),
		InsideTemp:              cloneFloat(s.InsideTemp),
		OutsideTemp:             cloneFloat(s.OutsideTemp),
		IsClimateOn:             cloneBool(s.IsClimateOn),
		DriverTempSetting:       cloneFloat(s.DriverTempSetting),
		PassengerTempSetting:    cloneFloat(s.PassengerTempSetting),
		PreconditioningEnabled:  cloneBool(s.PreconditioningEnabled),
		Locked:                  cloneBool(s.Locked),
		SentryMode:              cloneBool(s.SentryMode),
		Doors:                   doors,
		FdWindowOpen:            cloneBool(s.FdWindowOpen),
		FpWindowOpen:            cloneBool(s.FpWindowOpen),
		RdWindowOpen:            cloneBool(s.RdWindowOpen),
		RpWindowOpen:            cloneBool(s.RpWindowOpen),
		TpmsPressureFl:          cloneFloat(s.TpmsPressureFl),
		TpmsPressureFr:          cloneFloat(s.TpmsPressureFr),
		TpmsPressureRl:          cloneFloat(s.TpmsPressureRl),
		TpmsPressureRr:          cloneFloat(s.TpmsPressureRr),
		VehicleName:             cloneString(s.VehicleName),
		CarVersion:              cloneString(s.CarVersion),
		SoftwareUpdateVersion:   cloneString(s.SoftwareUpdateVersion),
		CarType:                 cloneString(s.CarType),
		TrimBadging:             cloneString(s.TrimBadging),
		ExteriorColor:           cloneString(s.ExteriorColor),
		WheelType:               cloneString(s.WheelType),
		invertPackCurrent:       s.invertPackCurrent,
	}
}

// EffectiveState returns "online" or "asleep" for TeslaMate's /api/1/vehicles state machine.
func (s VehicleSnapshot) EffectiveState(now time.Time, sleepGrace time.Duration) string {
	if s.Connected {
		return "online"
	}

	// Guard against brief cellular dropouts mid-drive: hold "online" longer if in gear/moving.
	inDrive := s.ShiftState != nil && (*s.ShiftState == "D" || *s.ShiftState == "R" || *s.ShiftState == "N")
	moving := s.Speed != nil && *s.Speed > 0

	if !s.DisconnectedAt.IsZero() {
		grace := sleepGrace
		if inDrive || moving {
			grace = sleepGrace * 4
		}
		if now.Sub(s.DisconnectedAt) < grace {
			return "online"
		}
		return "asleep"
	}

	// Restored from disk or seeded without a live connectivity event yet:
	if !s.UpdatedAt.IsZero() && now.Sub(s.UpdatedAt) < sleepGrace {
		return "online"
	}
	return "asleep"
}

// DisplayName returns the vehicle's name or falls back to its VIN.
func (s VehicleSnapshot) DisplayName() string {
	if s.VehicleName != nil && strings.TrimSpace(*s.VehicleName) != "" {
		return *s.VehicleName
	}
	return s.VIN
}

// PowerKW returns instantaneous battery power in kW (positive = discharging/driving,
// negative = regen/charging) matching TeslaMate's convention.
// Note: Tesla Fleet Telemetry PackCurrent is negative while discharging and positive while charging.
func (s VehicleSnapshot) PowerKW() (float64, bool) {
	if s.PackVoltage != nil && s.PackCurrent != nil {
		// Flip Tesla's BMS sign to TeslaMate's convention (positive = discharge).
		current := -*s.PackCurrent
		if s.invertPackCurrent {
			current = -current
		}
		return (*s.PackVoltage * current) / 1000.0, true
	}
	if s.DCChargingPower != nil && *s.DCChargingPower > 0 {
		return -*s.DCChargingPower, true
	}
	if s.ACChargingPower != nil && *s.ACChargingPower > 0 {
		return -*s.ACChargingPower, true
	}
	return 0, false
}

// ChargerPowerKW returns active charger power in kW (positive integer in Tesla's charge_state).
func (s VehicleSnapshot) ChargerPowerKW() *int {
	if s.DCChargingPower != nil && *s.DCChargingPower > 0 {
		v := int(math.Round(*s.DCChargingPower))
		return &v
	}
	if s.ACChargingPower != nil && *s.ACChargingPower > 0 {
		v := int(math.Round(*s.ACChargingPower))
		return &v
	}
	v := 0
	return &v
}

// ChargeEnergyAddedKWh returns the latest AC or DC session charging energy in kWh.
func (s VehicleSnapshot) ChargeEnergyAddedKWh() float64 {
	if s.DCChargingEnergyIn != nil && *s.DCChargingEnergyIn > 0 {
		return *s.DCChargingEnergyIn
	}
	if s.ACChargingEnergyIn != nil && *s.ACChargingEnergyIn > 0 {
		return *s.ACChargingEnergyIn
	}
	return 0
}

// EffectiveBatteryLevel returns displayed BatteryLevel or falls back to BMS Soc.
func (s VehicleSnapshot) EffectiveBatteryLevel() *float64 {
	if s.BatteryLevel != nil {
		return s.BatteryLevel
	}
	return s.Soc
}

// EffectiveRange returns RatedRange or falls back to IdealRange.
func (s VehicleSnapshot) EffectiveRange() *float64 {
	if s.RatedRange != nil {
		return s.RatedRange
	}
	return s.IdealRange
}

// FormatCSV builds the Tesla legacy streaming `data:update` value string:
// "<unix_ms>,<col1>,<col2>,..." in the exact column order requested by the client.
func (s VehicleSnapshot) FormatCSV(columns []string) string {
	if len(columns) == 0 {
		columns = DefaultColumns
	}

	parts := make([]string, 0, len(columns)+1)
	parts = append(parts, strconv.FormatInt(s.UpdatedAt.UnixMilli(), 10))

	for _, col := range columns {
		switch strings.TrimSpace(col) {
		case "speed":
			parts = append(parts, formatRoundedInt(s.Speed))
		case "odometer":
			parts = append(parts, formatFloat(s.Odometer, 2))
		case "soc":
			parts = append(parts, formatRoundedInt(s.EffectiveBatteryLevel()))
		case "elevation":
			parts = append(parts, "")
		case "est_heading", "heading":
			parts = append(parts, formatRoundedInt(s.Heading))
		case "est_lat":
			parts = append(parts, formatFloat(s.Latitude, 6))
		case "est_lng":
			parts = append(parts, formatFloat(s.Longitude, 6))
		case "power":
			if kw, ok := s.PowerKW(); ok {
				parts = append(parts, strconv.FormatInt(int64(math.Round(kw)), 10))
			} else {
				parts = append(parts, "")
			}
		case "shift_state":
			if s.ShiftState != nil {
				parts = append(parts, *s.ShiftState)
			} else {
				parts = append(parts, "")
			}
		case "range":
			parts = append(parts, formatRoundedInt(s.EffectiveRange()))
		case "est_range":
			parts = append(parts, formatRoundedInt(s.EstRange))
		default:
			parts = append(parts, "")
		}
	}

	return strings.Join(parts, ",")
}

// VehicleStatus is a lightweight summary exposed by /status.
type VehicleStatus struct {
	ID        int64     `json:"id"`
	VIN       string    `json:"vin"`
	Name      string    `json:"name"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
}

// HubStats reports diagnostic counters for /status.
type HubStats struct {
	MessagesReceived  uint64          `json:"messages_received"`
	MessagesPublished uint64          `json:"messages_published"`
	DecodeErrors      uint64          `json:"decode_errors"`
	ActiveSubscribers int             `json:"active_subscribers"`
	Vehicles          []VehicleStatus `json:"vehicles"`
}

// Options configures optional Hub behaviors.
type Options struct {
	MinEmitInterval   time.Duration
	InvertPackCurrent bool
	StateFile         string
	SleepGracePeriod  time.Duration
	SeedVINs          []string
	Logger            *slog.Logger
}

// Hub merges incoming per-VIN telemetry updates, tracks connectivity state,
// optionally persists snapshots to disk, and fans out updates to WebSocket clients.
type Hub struct {
	mu                sync.RWMutex
	snapshots         map[string]*VehicleSnapshot
	lastEmit          map[string]time.Time
	subscribers       map[string]map[uint64]chan VehicleSnapshot
	nextSubID         uint64
	minEmitInterval   time.Duration
	invertPackCurrent bool
	stateFile         string
	sleepGracePeriod  time.Duration
	logger            *slog.Logger

	dirty        atomic.Bool
	saveInFlight atomic.Bool
	saveMu       sync.Mutex
	saveWG       sync.WaitGroup
	lastSaved    time.Time

	messagesReceived  atomic.Uint64
	messagesPublished atomic.Uint64
	decodeErrors      atomic.Uint64
}

// NewHub creates a new telemetry state hub.
func NewHub(minEmitInterval time.Duration, invertPackCurrent bool) *Hub {
	return NewHubWithOptions(Options{
		MinEmitInterval:   minEmitInterval,
		InvertPackCurrent: invertPackCurrent,
		SleepGracePeriod:  90 * time.Second,
	})
}

// NewHubWithOptions creates a Hub with persistence, sleep grace period, and optional seed VINs.
func NewHubWithOptions(opts Options) *Hub {
	if opts.SleepGracePeriod <= 0 {
		opts.SleepGracePeriod = 90 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	h := &Hub{
		snapshots:         make(map[string]*VehicleSnapshot),
		lastEmit:          make(map[string]time.Time),
		subscribers:       make(map[string]map[uint64]chan VehicleSnapshot),
		minEmitInterval:   opts.MinEmitInterval,
		invertPackCurrent: opts.InvertPackCurrent,
		stateFile:         opts.StateFile,
		sleepGracePeriod:  opts.SleepGracePeriod,
		logger:            opts.Logger,
	}

	if h.stateFile != "" {
		if err := h.LoadFromDisk(); err != nil && !os.IsNotExist(err) {
			h.logger.Warn("failed to load persisted state file", "path", h.stateFile, "error", err)
		}
	}

	for _, vin := range opts.SeedVINs {
		v := strings.ToUpper(strings.TrimSpace(vin))
		if v == "" {
			continue
		}
		if _, exists := h.snapshots[v]; !exists {
			h.snapshots[v] = &VehicleSnapshot{
				ID:                VehicleID(v),
				VIN:               v,
				Connected:         false,
				invertPackCurrent: h.invertPackCurrent,
			}
		}
	}

	return h
}

// SleepGracePeriod returns the configured sleep grace duration.
func (h *Hub) SleepGracePeriod() time.Duration {
	return h.sleepGracePeriod
}

// RecordDecodeError increments the decode error counter.
func (h *Hub) RecordDecodeError() {
	h.decodeErrors.Add(1)
}

// ApplyConnectivity updates a vehicle's online/asleep connectivity status.
func (h *Hub) ApplyConnectivity(c decoder.ConnectivityUpdate) {
	vin := strings.ToUpper(strings.TrimSpace(c.VIN))
	if vin == "" {
		return
	}
	h.messagesReceived.Add(1)

	h.mu.Lock()
	snap := h.ensureSnapshotLocked(vin)
	ts := c.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	if c.Connected {
		snap.Connected = true
		snap.DisconnectedAt = time.Time{}
		snap.UpdatedAt = ts
	} else {
		snap.Connected = false
		snap.DisconnectedAt = ts
	}
	h.mu.Unlock()

	h.markDirtyAndMaybeSave(false)
}

// Apply merges a TelemetryUpdate into the VIN's cached state and notifies subscribers.
func (h *Hub) Apply(u decoder.TelemetryUpdate) {
	vin := strings.ToUpper(strings.TrimSpace(u.VIN))
	if vin == "" {
		return
	}
	h.messagesReceived.Add(1)

	h.mu.Lock()
	snap := h.ensureSnapshotLocked(vin)

	// Receiving live telemetry implies the vehicle is online.
	snap.Connected = true
	snap.DisconnectedAt = time.Time{}

	if !u.Timestamp.IsZero() {
		snap.UpdatedAt = u.Timestamp
	} else {
		snap.UpdatedAt = time.Now().UTC()
	}

	// Drive & location
	if u.Speed != nil {
		snap.Speed = cloneFloat(u.Speed)
	}
	if u.Odometer != nil {
		snap.Odometer = cloneFloat(u.Odometer)
	}
	if u.Latitude != nil {
		snap.Latitude = cloneFloat(u.Latitude)
	}
	if u.Longitude != nil {
		snap.Longitude = cloneFloat(u.Longitude)
	}
	if u.Heading != nil {
		snap.Heading = cloneFloat(u.Heading)
	}
	if u.ShiftState != nil {
		snap.ShiftState = cloneString(u.ShiftState)
	}
	if u.PackVoltage != nil {
		snap.PackVoltage = cloneFloat(u.PackVoltage)
	}
	if u.PackCurrent != nil {
		snap.PackCurrent = cloneFloat(u.PackCurrent)
	}

	// Battery & range
	if u.BatteryLevel != nil {
		snap.BatteryLevel = cloneFloat(u.BatteryLevel)
	}
	if u.Soc != nil {
		snap.Soc = cloneFloat(u.Soc)
	}
	if u.RatedRange != nil {
		snap.RatedRange = cloneFloat(u.RatedRange)
	}
	if u.IdealRange != nil {
		snap.IdealRange = cloneFloat(u.IdealRange)
	}
	if u.EstRange != nil {
		snap.EstRange = cloneFloat(u.EstRange)
	}
	if u.ChargeLimitSoc != nil {
		snap.ChargeLimitSoc = cloneFloat(u.ChargeLimitSoc)
	}

	// Charging
	if u.ChargingState != nil {
		snap.ChargingState = cloneString(u.ChargingState)
	}
	if u.ACChargingPower != nil {
		snap.ACChargingPower = cloneFloat(u.ACChargingPower)
	}
	if u.DCChargingPower != nil {
		snap.DCChargingPower = cloneFloat(u.DCChargingPower)
	}
	if u.ACChargingEnergyIn != nil {
		snap.ACChargingEnergyIn = cloneFloat(u.ACChargingEnergyIn)
	}
	if u.DCChargingEnergyIn != nil {
		snap.DCChargingEnergyIn = cloneFloat(u.DCChargingEnergyIn)
	}
	if u.ChargerVoltage != nil {
		snap.ChargerVoltage = cloneFloat(u.ChargerVoltage)
	}
	if u.ChargeAmps != nil {
		snap.ChargeAmps = cloneFloat(u.ChargeAmps)
	}
	if u.ChargerPhases != nil {
		snap.ChargerPhases = cloneInt32(u.ChargerPhases)
	}
	if u.ChargeCurrentRequest != nil {
		snap.ChargeCurrentRequest = cloneFloat(u.ChargeCurrentRequest)
	}
	if u.ChargeCurrentRequestMax != nil {
		snap.ChargeCurrentRequestMax = cloneFloat(u.ChargeCurrentRequestMax)
	}
	if u.FastChargerPresent != nil {
		snap.FastChargerPresent = cloneBool(u.FastChargerPresent)
	}
	if u.FastChargerType != nil {
		snap.FastChargerType = cloneString(u.FastChargerType)
	}
	if u.TimeToFullCharge != nil {
		snap.TimeToFullCharge = cloneFloat(u.TimeToFullCharge)
	}
	if u.ChargePortDoorOpen != nil {
		snap.ChargePortDoorOpen = cloneBool(u.ChargePortDoorOpen)
	}
	if u.ChargePortLatch != nil {
		snap.ChargePortLatch = cloneString(u.ChargePortLatch)
	}
	if u.BatteryHeaterOn != nil {
		snap.BatteryHeaterOn = cloneBool(u.BatteryHeaterOn)
	}

	// Climate
	if u.InsideTemp != nil {
		snap.InsideTemp = cloneFloat(u.InsideTemp)
	}
	if u.OutsideTemp != nil {
		snap.OutsideTemp = cloneFloat(u.OutsideTemp)
	}
	if u.IsClimateOn != nil {
		snap.IsClimateOn = cloneBool(u.IsClimateOn)
	}
	if u.DriverTempSetting != nil {
		snap.DriverTempSetting = cloneFloat(u.DriverTempSetting)
	}
	if u.PassengerTempSetting != nil {
		snap.PassengerTempSetting = cloneFloat(u.PassengerTempSetting)
	}
	if u.PreconditioningEnabled != nil {
		snap.PreconditioningEnabled = cloneBool(u.PreconditioningEnabled)
	}

	// Vehicle state, doors/windows, TPMS, software
	if u.Locked != nil {
		snap.Locked = cloneBool(u.Locked)
	}
	if u.SentryMode != nil {
		snap.SentryMode = cloneBool(u.SentryMode)
	}
	if u.Doors != nil {
		d := *u.Doors
		snap.Doors = &d
	}
	if u.FdWindowOpen != nil {
		snap.FdWindowOpen = cloneBool(u.FdWindowOpen)
	}
	if u.FpWindowOpen != nil {
		snap.FpWindowOpen = cloneBool(u.FpWindowOpen)
	}
	if u.RdWindowOpen != nil {
		snap.RdWindowOpen = cloneBool(u.RdWindowOpen)
	}
	if u.RpWindowOpen != nil {
		snap.RpWindowOpen = cloneBool(u.RpWindowOpen)
	}
	if u.TpmsPressureFl != nil {
		snap.TpmsPressureFl = cloneFloat(u.TpmsPressureFl)
	}
	if u.TpmsPressureFr != nil {
		snap.TpmsPressureFr = cloneFloat(u.TpmsPressureFr)
	}
	if u.TpmsPressureRl != nil {
		snap.TpmsPressureRl = cloneFloat(u.TpmsPressureRl)
	}
	if u.TpmsPressureRr != nil {
		snap.TpmsPressureRr = cloneFloat(u.TpmsPressureRr)
	}
	if u.VehicleName != nil {
		snap.VehicleName = cloneString(u.VehicleName)
	}
	if u.CarVersion != nil {
		snap.CarVersion = cloneString(u.CarVersion)
	}
	if u.SoftwareUpdateVersion != nil {
		snap.SoftwareUpdateVersion = cloneString(u.SoftwareUpdateVersion)
	}

	// Vehicle config
	if u.CarType != nil {
		snap.CarType = cloneString(u.CarType)
	}
	if u.TrimBadging != nil {
		snap.TrimBadging = cloneString(u.TrimBadging)
	}
	if u.ExteriorColor != nil {
		snap.ExteriorColor = cloneString(u.ExteriorColor)
	}
	if u.WheelType != nil {
		snap.WheelType = cloneString(u.WheelType)
	}

	now := time.Now()
	shouldEmit := true
	if h.minEmitInterval > 0 {
		if last, exists := h.lastEmit[vin]; exists && now.Sub(last) < h.minEmitInterval {
			shouldEmit = false
		}
	}
	var cloned VehicleSnapshot
	var subs []chan VehicleSnapshot
	if shouldEmit {
		h.lastEmit[vin] = now
		cloned = snap.Clone()
		subs = make([]chan VehicleSnapshot, 0, len(h.subscribers[vin]))
		for _, ch := range h.subscribers[vin] {
			subs = append(subs, ch)
		}
	}
	h.mu.Unlock()

	h.markDirtyAndMaybeSave(false)

	if !shouldEmit {
		return
	}

	for _, ch := range subs {
		select {
		case ch <- cloned:
			h.messagesPublished.Add(1)
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- cloned:
				h.messagesPublished.Add(1)
			default:
			}
		}
	}
}

func (h *Hub) ensureSnapshotLocked(vin string) *VehicleSnapshot {
	snap, ok := h.snapshots[vin]
	if !ok {
		snap = &VehicleSnapshot{
			ID:                VehicleID(vin),
			VIN:               vin,
			invertPackCurrent: h.invertPackCurrent,
		}
		h.snapshots[vin] = snap
	}
	if snap.ID == 0 {
		snap.ID = VehicleID(vin)
	}
	return snap
}

// ListVehicles returns deep-copied snapshots of all known vehicles, sorted by VIN.
func (h *Hub) ListVehicles() []VehicleSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()

	out := make([]VehicleSnapshot, 0, len(h.snapshots))
	for _, snap := range h.snapshots {
		out = append(out, snap.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].VIN < out[j].VIN })
	return out
}

// GetVehicle looks up a vehicle by either its VIN or its numeric ID.
func (h *Hub) GetVehicle(idOrVIN string) (VehicleSnapshot, bool) {
	key := strings.TrimSpace(idOrVIN)
	upper := strings.ToUpper(key)
	parsedID, isNum := strconv.ParseInt(key, 10, 64)

	h.mu.RLock()
	defer h.mu.RUnlock()

	if snap, ok := h.snapshots[upper]; ok {
		return snap.Clone(), true
	}
	if isNum == nil {
		for _, snap := range h.snapshots {
			if snap.ID == parsedID {
				return snap.Clone(), true
			}
		}
	}
	return VehicleSnapshot{}, false
}

// Subscribe registers a listener for a VIN or numeric vehicle ID and returns
// the update channel, an unsubscribe function, and the current snapshot (if any).
func (h *Hub) Subscribe(idOrVIN string) (<-chan VehicleSnapshot, func(), *VehicleSnapshot) {
	key := strings.TrimSpace(idOrVIN)
	v := strings.ToUpper(key)
	parsedID, isNum := strconv.ParseInt(key, 10, 64)

	ch := make(chan VehicleSnapshot, 16)

	h.mu.Lock()
	// If the client subscribed using a numeric vehicle_id (TESLA_WSS_USE_VIN unset),
	// resolve it to the canonical VIN key.
	if isNum == nil {
		for vin, snap := range h.snapshots {
			if snap.ID == parsedID {
				v = vin
				break
			}
		}
	}

	h.nextSubID++
	id := h.nextSubID
	if h.subscribers[v] == nil {
		h.subscribers[v] = make(map[uint64]chan VehicleSnapshot)
	}
	h.subscribers[v][id] = ch

	var initial *VehicleSnapshot
	if snap, ok := h.snapshots[v]; ok && !snap.UpdatedAt.IsZero() {
		c := snap.Clone()
		initial = &c
	}
	h.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			h.mu.Lock()
			if m, ok := h.subscribers[v]; ok {
				delete(m, id)
				if len(m) == 0 {
					delete(h.subscribers, v)
				}
			}
			h.mu.Unlock()
		})
	}

	return ch, unsub, initial
}

// Stats returns a point-in-time snapshot of hub metrics.
func (h *Hub) Stats() HubStats {
	h.mu.RLock()
	defer h.mu.RUnlock()

	subCount := 0
	for _, m := range h.subscribers {
		subCount += len(m)
	}

	now := time.Now().UTC()
	vehicles := make([]VehicleStatus, 0, len(h.snapshots))
	for _, snap := range h.snapshots {
		vehicles = append(vehicles, VehicleStatus{
			ID:        snap.ID,
			VIN:       snap.VIN,
			Name:      snap.DisplayName(),
			State:     snap.EffectiveState(now, h.sleepGracePeriod),
			UpdatedAt: snap.UpdatedAt,
		})
	}
	sort.Slice(vehicles, func(i, j int) bool { return vehicles[i].VIN < vehicles[j].VIN })

	return HubStats{
		MessagesReceived:  h.messagesReceived.Load(),
		MessagesPublished: h.messagesPublished.Load(),
		DecodeErrors:      h.decodeErrors.Load(),
		ActiveSubscribers: subCount,
		Vehicles:          vehicles,
	}
}

type persistedState struct {
	Vehicles map[string]*VehicleSnapshot `json:"vehicles"`
}

// LoadFromDisk restores cached vehicle snapshots from StateFile.
func (h *Hub) LoadFromDisk() error {
	if h.stateFile == "" {
		return nil
	}
	raw, err := os.ReadFile(h.stateFile)
	if err != nil {
		return err
	}
	var ps persistedState
	if err := json.Unmarshal(raw, &ps); err != nil {
		return fmt.Errorf("parse state file: %w", err)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	for vin, snap := range ps.Vehicles {
		if snap == nil {
			continue
		}
		v := strings.ToUpper(strings.TrimSpace(vin))
		snap.VIN = v
		if snap.ID == 0 {
			snap.ID = VehicleID(v)
		}
		// On fresh start, assume disconnected until a live event arrives;
		// EffectiveState will treat recent snapshots as online and stale ones as asleep.
		snap.Connected = false
		snap.invertPackCurrent = h.invertPackCurrent
		h.snapshots[v] = snap
	}
	h.logger.Info("loaded persisted vehicle state", "path", h.stateFile, "vehicles", len(h.snapshots))
	return nil
}

// SaveToDisk atomically writes current vehicle snapshots to StateFile.
func (h *Hub) SaveToDisk() error {
	if h.stateFile == "" {
		return nil
	}

	h.saveMu.Lock()
	defer h.saveMu.Unlock()

	h.mu.RLock()
	ps := persistedState{
		Vehicles: make(map[string]*VehicleSnapshot, len(h.snapshots)),
	}
	for vin, snap := range h.snapshots {
		c := snap.Clone()
		ps.Vehicles[vin] = &c
	}
	h.mu.RUnlock()

	raw, err := json.MarshalIndent(ps, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(h.stateFile)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := h.stateFile + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, h.stateFile); err != nil {
		return err
	}
	h.dirty.Store(false)
	h.lastSaved = time.Now()
	return nil
}

// Close waits for any in-flight background save and performs a final flush to disk.
func (h *Hub) Close() error {
	h.saveWG.Wait()
	return h.SaveToDisk()
}

// markDirtyAndMaybeSave debounces disk writes (at most once every 15s unless forced).
func (h *Hub) markDirtyAndMaybeSave(force bool) {
	if h.stateFile == "" {
		return
	}
	h.dirty.Store(true)
	if !force {
		h.saveMu.Lock()
		tooSoon := time.Since(h.lastSaved) < 15*time.Second
		h.saveMu.Unlock()
		if tooSoon {
			return
		}
	}
	if !h.saveInFlight.CompareAndSwap(false, true) {
		return
	}
	h.saveWG.Add(1)
	go func() {
		defer h.saveWG.Done()
		defer h.saveInFlight.Store(false)
		if err := h.SaveToDisk(); err != nil {
			h.logger.Warn("failed to persist state file", "path", h.stateFile, "error", err)
		}
	}()
}

func cloneFloat(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneString(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneBool(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneInt32(p *int32) *int32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func formatRoundedInt(p *float64) string {
	if p == nil {
		return ""
	}
	return strconv.FormatInt(int64(math.Round(*p)), 10)
}

func formatFloat(p *float64, precision int) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("%.*f", precision, *p)
}
