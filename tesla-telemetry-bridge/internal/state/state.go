package state

import (
	"fmt"
	"math"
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

// VehicleSnapshot stores the latest merged telemetry state for a single VIN.
type VehicleSnapshot struct {
	VIN       string
	UpdatedAt time.Time

	Speed           *float64
	Odometer        *float64
	BatteryLevel    *float64
	Soc             *float64
	Latitude        *float64
	Longitude       *float64
	Heading         *float64
	ShiftState      *string
	RatedRange      *float64
	IdealRange      *float64
	EstRange        *float64
	PackVoltage     *float64
	PackCurrent     *float64
	ACChargingPower *float64
	DCChargingPower *float64

	invertPackCurrent bool
}

// Clone returns a deep copy of the snapshot so subscribers can read safely.
func (s VehicleSnapshot) Clone() VehicleSnapshot {
	return VehicleSnapshot{
		VIN:               s.VIN,
		UpdatedAt:         s.UpdatedAt,
		Speed:             cloneFloat(s.Speed),
		Odometer:          cloneFloat(s.Odometer),
		BatteryLevel:      cloneFloat(s.BatteryLevel),
		Soc:               cloneFloat(s.Soc),
		Latitude:          cloneFloat(s.Latitude),
		Longitude:         cloneFloat(s.Longitude),
		Heading:           cloneFloat(s.Heading),
		ShiftState:        cloneString(s.ShiftState),
		RatedRange:        cloneFloat(s.RatedRange),
		IdealRange:        cloneFloat(s.IdealRange),
		EstRange:          cloneFloat(s.EstRange),
		PackVoltage:       cloneFloat(s.PackVoltage),
		PackCurrent:       cloneFloat(s.PackCurrent),
		ACChargingPower:   cloneFloat(s.ACChargingPower),
		DCChargingPower:   cloneFloat(s.DCChargingPower),
		invertPackCurrent: s.invertPackCurrent,
	}
}

// PowerKW returns the instantaneous battery power in kW (positive = discharge,
// negative = regen/charging) if calculable from pack voltage/current or charging power.
func (s VehicleSnapshot) PowerKW() (float64, bool) {
	if s.PackVoltage != nil && s.PackCurrent != nil {
		current := *s.PackCurrent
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
			if s.BatteryLevel != nil {
				parts = append(parts, formatRoundedInt(s.BatteryLevel))
			} else {
				parts = append(parts, formatRoundedInt(s.Soc))
			}
		case "elevation":
			// Fleet Telemetry does not currently emit GPS altitude/elevation.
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
			if s.RatedRange != nil {
				parts = append(parts, formatFloat(s.RatedRange, 1))
			} else {
				parts = append(parts, formatFloat(s.IdealRange, 1))
			}
		case "est_range":
			parts = append(parts, formatFloat(s.EstRange, 1))
		default:
			parts = append(parts, "")
		}
	}

	return strings.Join(parts, ",")
}

// VehicleStatus is a lightweight summary exposed by /status.
type VehicleStatus struct {
	VIN       string    `json:"vin"`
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

// Hub merges incoming per-VIN telemetry updates and fans them out to subscribed WebSocket clients.
type Hub struct {
	mu                sync.RWMutex
	snapshots         map[string]*VehicleSnapshot
	lastEmit          map[string]time.Time
	subscribers       map[string]map[uint64]chan VehicleSnapshot
	nextSubID         uint64
	minEmitInterval   time.Duration
	invertPackCurrent bool

	messagesReceived  atomic.Uint64
	messagesPublished atomic.Uint64
	decodeErrors      atomic.Uint64
}

// NewHub creates a new telemetry state hub.
func NewHub(minEmitInterval time.Duration, invertPackCurrent bool) *Hub {
	return &Hub{
		snapshots:         make(map[string]*VehicleSnapshot),
		lastEmit:          make(map[string]time.Time),
		subscribers:       make(map[string]map[uint64]chan VehicleSnapshot),
		minEmitInterval:   minEmitInterval,
		invertPackCurrent: invertPackCurrent,
	}
}

// RecordDecodeError increments the decode error counter.
func (h *Hub) RecordDecodeError() {
	h.decodeErrors.Add(1)
}

// Apply merges a TelemetryUpdate into the VIN's cached state and notifies subscribers.
func (h *Hub) Apply(u decoder.TelemetryUpdate) {
	if u.VIN == "" {
		return
	}
	h.messagesReceived.Add(1)

	h.mu.Lock()
	snap, ok := h.snapshots[u.VIN]
	if !ok {
		snap = &VehicleSnapshot{
			VIN:               u.VIN,
			invertPackCurrent: h.invertPackCurrent,
		}
		h.snapshots[u.VIN] = snap
	}

	if !u.Timestamp.IsZero() {
		snap.UpdatedAt = u.Timestamp
	} else {
		snap.UpdatedAt = time.Now().UTC()
	}
	if u.Speed != nil {
		snap.Speed = cloneFloat(u.Speed)
	}
	if u.Odometer != nil {
		snap.Odometer = cloneFloat(u.Odometer)
	}
	if u.BatteryLevel != nil {
		snap.BatteryLevel = cloneFloat(u.BatteryLevel)
	}
	if u.Soc != nil {
		snap.Soc = cloneFloat(u.Soc)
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
	if u.RatedRange != nil {
		snap.RatedRange = cloneFloat(u.RatedRange)
	}
	if u.IdealRange != nil {
		snap.IdealRange = cloneFloat(u.IdealRange)
	}
	if u.EstRange != nil {
		snap.EstRange = cloneFloat(u.EstRange)
	}
	if u.PackVoltage != nil {
		snap.PackVoltage = cloneFloat(u.PackVoltage)
	}
	if u.PackCurrent != nil {
		snap.PackCurrent = cloneFloat(u.PackCurrent)
	}
	if u.ACChargingPower != nil {
		snap.ACChargingPower = cloneFloat(u.ACChargingPower)
	}
	if u.DCChargingPower != nil {
		snap.DCChargingPower = cloneFloat(u.DCChargingPower)
	}

	now := time.Now()
	if h.minEmitInterval > 0 {
		if last, exists := h.lastEmit[u.VIN]; exists && now.Sub(last) < h.minEmitInterval {
			h.mu.Unlock()
			return
		}
	}
	h.lastEmit[u.VIN] = now

	cloned := snap.Clone()
	subs := make([]chan VehicleSnapshot, 0, len(h.subscribers[u.VIN]))
	for _, ch := range h.subscribers[u.VIN] {
		subs = append(subs, ch)
	}
	h.mu.Unlock()

	for _, ch := range subs {
		// Non-blocking fan-out: if a subscriber falls behind, drop the oldest buffered frame.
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

// Subscribe registers a listener for a VIN and returns the update channel,
// an unsubscribe function, and the current snapshot (if one has been received).
func (h *Hub) Subscribe(vin string) (<-chan VehicleSnapshot, func(), *VehicleSnapshot) {
	ch := make(chan VehicleSnapshot, 16)

	h.mu.Lock()
	h.nextSubID++
	id := h.nextSubID
	if h.subscribers[vin] == nil {
		h.subscribers[vin] = make(map[uint64]chan VehicleSnapshot)
	}
	h.subscribers[vin][id] = ch

	var initial *VehicleSnapshot
	if snap, ok := h.snapshots[vin]; ok {
		c := snap.Clone()
		initial = &c
	}
	h.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			h.mu.Lock()
			if m, ok := h.subscribers[vin]; ok {
				delete(m, id)
				if len(m) == 0 {
					delete(h.subscribers, vin)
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

	vehicles := make([]VehicleStatus, 0, len(h.snapshots))
	for vin, snap := range h.snapshots {
		vehicles = append(vehicles, VehicleStatus{
			VIN:       vin,
			UpdatedAt: snap.UpdatedAt,
		})
	}

	return HubStats{
		MessagesReceived:  h.messagesReceived.Load(),
		MessagesPublished: h.messagesPublished.Load(),
		DecodeErrors:      h.decodeErrors.Load(),
		ActiveSubscribers: subCount,
		Vehicles:          vehicles,
	}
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
