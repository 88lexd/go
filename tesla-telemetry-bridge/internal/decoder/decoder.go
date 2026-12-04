package decoder

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// DoorsSnapshot captures open/closed state of vehicle doors and trunks.
type DoorsSnapshot struct {
	DriverFront    bool `json:"driver_front"`
	DriverRear     bool `json:"driver_rear"`
	PassengerFront bool `json:"passenger_front"`
	PassengerRear  bool `json:"passenger_rear"`
	TrunkFront     bool `json:"trunk_front"`
	TrunkRear      bool `json:"trunk_rear"`
}

// ConnectivityUpdate captures a vehicle CONNECTED / DISCONNECTED event from
// fleet-telemetry's *_connectivity ZMQ topic.
type ConnectivityUpdate struct {
	VIN       string
	Connected bool
	Timestamp time.Time
}

// TelemetryUpdate contains all Fleet Telemetry fields mapped to TeslaMate's
// streaming WebSocket and local REST API (/api/1/vehicles/.../vehicle_data).
// Nil pointers mean the field was not present in this batch and should retain
// its prior cached value.
type TelemetryUpdate struct {
	VIN       string
	Timestamp time.Time

	// Drive & location
	Speed       *float64 // mph
	Odometer    *float64 // miles
	Latitude    *float64 // decimal degrees
	Longitude   *float64 // decimal degrees
	Heading     *float64 // degrees
	ShiftState  *string  // "P", "R", "N", "D", or "" (explicitly cleared)
	PackVoltage *float64 // volts
	PackCurrent *float64 // amps (Tesla Fleet Telemetry: negative=discharge, positive=charge)

	// Battery & range
	BatteryLevel   *float64 // % (displayed level)
	Soc            *float64 // % (BMS state of charge)
	RatedRange     *float64 // miles
	IdealRange     *float64 // miles
	EstRange       *float64 // miles
	ChargeLimitSoc *float64 // %

	// Charging
	ChargingState           *string  // "Disconnected", "NoPower", "Starting", "Charging", "Complete", "Stopped"
	ACChargingPower         *float64 // kW
	DCChargingPower         *float64 // kW
	ACChargingEnergyIn      *float64 // kWh
	DCChargingEnergyIn      *float64 // kWh
	ChargerVoltage          *float64 // V
	ChargeAmps              *float64 // A
	ChargerPhases           *int32   // 1, 2, or 3
	ChargeCurrentRequest    *float64 // A
	ChargeCurrentRequestMax *float64 // A
	FastChargerPresent      *bool
	FastChargerType         *string
	TimeToFullCharge        *float64 // hours
	ChargePortDoorOpen      *bool
	ChargePortLatch         *string // "Engaged", "Disengaged", "Blocking", "SNA"
	BatteryHeaterOn         *bool

	// Climate
	InsideTemp             *float64 // C
	OutsideTemp            *float64 // C
	IsClimateOn            *bool
	DriverTempSetting      *float64 // C
	PassengerTempSetting   *float64 // C
	PreconditioningEnabled *bool

	// Vehicle state, doors/windows, TPMS, software
	Locked                *bool
	SentryMode            *bool
	Doors                 *DoorsSnapshot
	FdWindowOpen          *bool
	FpWindowOpen          *bool
	RdWindowOpen          *bool
	RpWindowOpen          *bool
	TpmsPressureFl        *float64 // bar
	TpmsPressureFr        *float64 // bar
	TpmsPressureRl        *float64 // bar
	TpmsPressureRr        *float64 // bar
	VehicleName           *string
	CarVersion            *string
	SoftwareUpdateVersion *string

	// Vehicle config
	CarType       *string
	TrimBadging   *string
	ExteriorColor *string
	WheelType     *string
}

// IsVehicleTopic returns true if the ZMQ topic carries vehicle telemetry ("V")
// records emitted by teslamotors/fleet-telemetry (e.g. "tesla_V" or "V").
func IsVehicleTopic(topic string) bool {
	if topic == "" || topic == "V" {
		return true
	}
	return strings.HasSuffix(topic, "_V")
}

// IsConnectivityTopic returns true if the ZMQ topic carries connectivity events
// (e.g. "tesla_connectivity" or "connectivity").
func IsConnectivityTopic(topic string) bool {
	return topic == "connectivity" || strings.HasSuffix(topic, "_connectivity")
}

// DecodePayload unmarshals a fleet-telemetry ZMQ payload into a protos.Payload.
// Automatically supports both binary Protobuf (transmit_decoded_records=false)
// and protojson JSON payloads (transmit_decoded_records=true).
func DecodePayload(raw []byte) (*protos.Payload, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("empty payload")
	}

	payload := &protos.Payload{}
	if trimmed[0] == '{' {
		opts := protojson.UnmarshalOptions{DiscardUnknown: true}
		if err := opts.Unmarshal(trimmed, payload); err != nil {
			return nil, fmt.Errorf("unmarshal protojson payload: %w", err)
		}
		return payload, nil
	}

	if err := proto.Unmarshal(raw, payload); err != nil {
		return nil, fmt.Errorf("unmarshal protobuf payload: %w", err)
	}
	return payload, nil
}

// DecodeConnectivity unmarshals a fleet-telemetry *_connectivity ZMQ payload.
func DecodeConnectivity(raw []byte) (ConnectivityUpdate, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ConnectivityUpdate{}, fmt.Errorf("empty connectivity payload")
	}

	msg := &protos.VehicleConnectivity{}
	if trimmed[0] == '{' {
		opts := protojson.UnmarshalOptions{DiscardUnknown: true}
		if err := opts.Unmarshal(trimmed, msg); err != nil {
			return ConnectivityUpdate{}, fmt.Errorf("unmarshal protojson connectivity: %w", err)
		}
	} else {
		if err := proto.Unmarshal(raw, msg); err != nil {
			return ConnectivityUpdate{}, fmt.Errorf("unmarshal protobuf connectivity: %w", err)
		}
	}

	vin := strings.TrimSpace(msg.GetVin())
	if vin == "" {
		return ConnectivityUpdate{}, fmt.Errorf("connectivity payload missing VIN")
	}

	ts := time.Now().UTC()
	if msg.GetCreatedAt() != nil && msg.GetCreatedAt().IsValid() {
		ts = msg.GetCreatedAt().AsTime().UTC()
	}

	switch msg.GetStatus() {
	case protos.ConnectivityEvent_CONNECTED:
		return ConnectivityUpdate{VIN: vin, Connected: true, Timestamp: ts}, nil
	case protos.ConnectivityEvent_DISCONNECTED:
		return ConnectivityUpdate{VIN: vin, Connected: false, Timestamp: ts}, nil
	default:
		return ConnectivityUpdate{}, fmt.Errorf("unknown connectivity status %v", msg.GetStatus())
	}
}

// ExtractUpdate converts a decoded Fleet Telemetry Payload into a TelemetryUpdate.
func ExtractUpdate(p *protos.Payload) (TelemetryUpdate, error) {
	if p == nil {
		return TelemetryUpdate{}, fmt.Errorf("nil payload")
	}

	ts := time.Now().UTC()
	if p.GetCreatedAt() != nil && p.GetCreatedAt().IsValid() {
		ts = p.GetCreatedAt().AsTime().UTC()
	}

	u := TelemetryUpdate{
		VIN:       strings.TrimSpace(p.GetVin()),
		Timestamp: ts,
	}

	for _, datum := range p.GetData() {
		if datum == nil || datum.GetValue() == nil {
			continue
		}
		val := datum.GetValue()

		if isInvalid(val) {
			if datum.GetKey() == protos.Field_Gear {
				empty := ""
				u.ShiftState = &empty
			}
			continue
		}

		switch datum.GetKey() {
		// Drive & location
		case protos.Field_VehicleSpeed:
			if f, ok := asFloat64(val); ok {
				u.Speed = &f
			}
		case protos.Field_Odometer:
			if f, ok := asFloat64(val); ok {
				u.Odometer = &f
			}
		case protos.Field_Location:
			if lat, lng, ok := asLocation(val); ok {
				u.Latitude = &lat
				u.Longitude = &lng
			}
		case protos.Field_GpsHeading:
			if f, ok := asFloat64(val); ok {
				u.Heading = &f
			}
		case protos.Field_Gear:
			if s, ok := asShiftState(val); ok {
				u.ShiftState = &s
			}
		case protos.Field_PackVoltage:
			if f, ok := asFloat64(val); ok {
				u.PackVoltage = &f
			}
		case protos.Field_PackCurrent:
			if f, ok := asFloat64(val); ok {
				u.PackCurrent = &f
			}

		// Battery & range
		case protos.Field_BatteryLevel:
			if f, ok := asFloat64(val); ok {
				u.BatteryLevel = &f
			}
		case protos.Field_Soc:
			if f, ok := asFloat64(val); ok {
				u.Soc = &f
			}
		case protos.Field_RatedRange:
			if f, ok := asFloat64(val); ok {
				u.RatedRange = &f
			}
		case protos.Field_IdealBatteryRange:
			if f, ok := asFloat64(val); ok {
				u.IdealRange = &f
			}
		case protos.Field_EstBatteryRange:
			if f, ok := asFloat64(val); ok {
				u.EstRange = &f
			}
		case protos.Field_ChargeLimitSoc:
			if f, ok := asFloat64(val); ok {
				u.ChargeLimitSoc = &f
			}

		// Charging
		case protos.Field_DetailedChargeState, protos.Field_ChargeState:
			if s, ok := asChargingState(val); ok {
				u.ChargingState = &s
			}
		case protos.Field_ACChargingPower:
			if f, ok := asFloat64(val); ok {
				u.ACChargingPower = &f
			}
		case protos.Field_DCChargingPower:
			if f, ok := asFloat64(val); ok {
				u.DCChargingPower = &f
			}
		case protos.Field_ACChargingEnergyIn:
			if f, ok := asFloat64(val); ok {
				u.ACChargingEnergyIn = &f
			}
		case protos.Field_DCChargingEnergyIn:
			if f, ok := asFloat64(val); ok {
				u.DCChargingEnergyIn = &f
			}
		case protos.Field_ChargerVoltage:
			if f, ok := asFloat64(val); ok {
				u.ChargerVoltage = &f
			}
		case protos.Field_ChargeAmps:
			if f, ok := asFloat64(val); ok {
				u.ChargeAmps = &f
			}
		case protos.Field_ChargerPhases:
			if f, ok := asFloat64(val); ok {
				p := int32(f)
				u.ChargerPhases = &p
			}
		case protos.Field_ChargeCurrentRequest:
			if f, ok := asFloat64(val); ok {
				u.ChargeCurrentRequest = &f
			}
		case protos.Field_ChargeCurrentRequestMax:
			if f, ok := asFloat64(val); ok {
				u.ChargeCurrentRequestMax = &f
			}
		case protos.Field_FastChargerPresent:
			if b, ok := asBool(val); ok {
				u.FastChargerPresent = &b
			}
		case protos.Field_FastChargerType:
			if s, ok := asFastChargerType(val); ok {
				u.FastChargerType = &s
			}
		case protos.Field_TimeToFullCharge:
			if f, ok := asFloat64(val); ok {
				u.TimeToFullCharge = &f
			}
		case protos.Field_ChargePortDoorOpen:
			if b, ok := asBool(val); ok {
				u.ChargePortDoorOpen = &b
			}
		case protos.Field_ChargePortLatch:
			if s, ok := asChargePortLatch(val); ok {
				u.ChargePortLatch = &s
			}
		case protos.Field_BatteryHeaterOn:
			if b, ok := asBool(val); ok {
				u.BatteryHeaterOn = &b
			}

		// Climate
		case protos.Field_InsideTemp:
			if f, ok := asFloat64(val); ok {
				u.InsideTemp = &f
			}
		case protos.Field_OutsideTemp:
			if f, ok := asFloat64(val); ok {
				u.OutsideTemp = &f
			}
		case protos.Field_HvacPower:
			if b, ok := asHvacOn(val); ok {
				u.IsClimateOn = &b
			}
		case protos.Field_HvacLeftTemperatureRequest:
			if f, ok := asFloat64(val); ok {
				u.DriverTempSetting = &f
			}
		case protos.Field_HvacRightTemperatureRequest:
			if f, ok := asFloat64(val); ok {
				u.PassengerTempSetting = &f
			}
		case protos.Field_PreconditioningEnabled:
			if b, ok := asBool(val); ok {
				u.PreconditioningEnabled = &b
			}

		// Vehicle state, doors/windows, TPMS, software
		case protos.Field_Locked:
			if b, ok := asBool(val); ok {
				u.Locked = &b
			}
		case protos.Field_SentryMode:
			if b, ok := asSentryOn(val); ok {
				u.SentryMode = &b
			}
		case protos.Field_DoorState:
			if d, ok := asDoors(val); ok {
				u.Doors = d
			}
		case protos.Field_FdWindow:
			if b, ok := asWindowOpen(val); ok {
				u.FdWindowOpen = &b
			}
		case protos.Field_FpWindow:
			if b, ok := asWindowOpen(val); ok {
				u.FpWindowOpen = &b
			}
		case protos.Field_RdWindow:
			if b, ok := asWindowOpen(val); ok {
				u.RdWindowOpen = &b
			}
		case protos.Field_RpWindow:
			if b, ok := asWindowOpen(val); ok {
				u.RpWindowOpen = &b
			}
		case protos.Field_TpmsPressureFl:
			if f, ok := asFloat64(val); ok {
				u.TpmsPressureFl = &f
			}
		case protos.Field_TpmsPressureFr:
			if f, ok := asFloat64(val); ok {
				u.TpmsPressureFr = &f
			}
		case protos.Field_TpmsPressureRl:
			if f, ok := asFloat64(val); ok {
				u.TpmsPressureRl = &f
			}
		case protos.Field_TpmsPressureRr:
			if f, ok := asFloat64(val); ok {
				u.TpmsPressureRr = &f
			}
		case protos.Field_VehicleName:
			if s, ok := asString(val); ok {
				u.VehicleName = &s
			}
		case protos.Field_Version:
			if s, ok := asString(val); ok {
				u.CarVersion = &s
			}
		case protos.Field_SoftwareUpdateVersion:
			if s, ok := asString(val); ok {
				u.SoftwareUpdateVersion = &s
			}

		// Vehicle config
		case protos.Field_CarType:
			if s, ok := asCarType(val); ok {
				u.CarType = &s
			}
		case protos.Field_Trim:
			if s, ok := asString(val); ok {
				u.TrimBadging = &s
			}
		case protos.Field_ExteriorColor:
			if s, ok := asString(val); ok {
				u.ExteriorColor = &s
			}
		case protos.Field_WheelType:
			if s, ok := asString(val); ok {
				u.WheelType = &s
			}
		}
	}

	if u.VIN == "" {
		return u, fmt.Errorf("payload missing VIN")
	}

	return u, nil
}

func isInvalid(v *protos.Value) bool {
	if inv, ok := v.GetValue().(*protos.Value_Invalid); ok && inv.Invalid {
		return true
	}
	return false
}

func asString(v *protos.Value) (string, bool) {
	if tv, ok := v.GetValue().(*protos.Value_StringValue); ok {
		return strings.TrimSpace(tv.StringValue), true
	}
	return "", false
}

func asBool(v *protos.Value) (bool, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_BooleanValue:
		return tv.BooleanValue, true
	case *protos.Value_IntValue:
		return tv.IntValue != 0, true
	case *protos.Value_StringValue:
		switch strings.ToLower(strings.TrimSpace(tv.StringValue)) {
		case "true", "1", "yes", "on":
			return true, true
		case "false", "0", "no", "off":
			return false, true
		}
	}
	return false, false
}

func asFloat64(v *protos.Value) (float64, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_DoubleValue:
		return tv.DoubleValue, true
	case *protos.Value_FloatValue:
		return float64(tv.FloatValue), true
	case *protos.Value_IntValue:
		return float64(tv.IntValue), true
	case *protos.Value_LongValue:
		return float64(tv.LongValue), true
	case *protos.Value_StringValue:
		s := strings.TrimSpace(tv.StringValue)
		if s == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func asLocation(v *protos.Value) (float64, float64, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_LocationValue:
		if tv.LocationValue == nil {
			return 0, 0, false
		}
		return tv.LocationValue.GetLatitude(), tv.LocationValue.GetLongitude(), true
	case *protos.Value_StringValue:
		return parseLocationString(tv.StringValue)
	default:
		return 0, 0, false
	}
}

func parseLocationString(s string) (float64, float64, bool) {
	var lat, lng float64
	var latQ, lngQ string
	n, err := fmt.Sscanf(strings.TrimSpace(s), "(%f %1s, %f %1s)", &lat, &latQ, &lng, &lngQ)
	if err != nil || n != 4 {
		return 0, 0, false
	}
	switch strings.ToUpper(latQ) {
	case "N":
	case "S":
		lat = -lat
	default:
		return 0, 0, false
	}
	switch strings.ToUpper(lngQ) {
	case "E":
	case "W":
		lng = -lng
	default:
		return 0, 0, false
	}
	return lat, lng, true
}

func asShiftState(v *protos.Value) (string, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_ShiftStateValue:
		return mapShiftStateEnum(tv.ShiftStateValue), true
	case *protos.Value_StringValue:
		return mapShiftStateString(tv.StringValue)
	default:
		return "", false
	}
}

func mapShiftStateEnum(s protos.ShiftState) string {
	switch s {
	case protos.ShiftState_ShiftStateP:
		return "P"
	case protos.ShiftState_ShiftStateR:
		return "R"
	case protos.ShiftState_ShiftStateN:
		return "N"
	case protos.ShiftState_ShiftStateD:
		return "D"
	default:
		return ""
	}
}

func mapShiftStateString(raw string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "P", "PARK", "SHIFTSTATEP":
		return "P", true
	case "R", "REVERSE", "SHIFTSTATER":
		return "R", true
	case "N", "NEUTRAL", "SHIFTSTATEN":
		return "N", true
	case "D", "DRIVE", "SHIFTSTATED":
		return "D", true
	case "", "SNA", "INVALID", "UNKNOWN", "SHIFTSTATESNA", "SHIFTSTATEINVALID", "SHIFTSTATEUNKNOWN":
		return "", true
	default:
		return "", false
	}
}

func asChargingState(v *protos.Value) (string, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_DetailedChargeStateValue:
		switch tv.DetailedChargeStateValue {
		case protos.DetailedChargeStateValue_DetailedChargeStateDisconnected:
			return "Disconnected", true
		case protos.DetailedChargeStateValue_DetailedChargeStateNoPower:
			return "NoPower", true
		case protos.DetailedChargeStateValue_DetailedChargeStateStarting:
			return "Starting", true
		case protos.DetailedChargeStateValue_DetailedChargeStateCharging:
			return "Charging", true
		case protos.DetailedChargeStateValue_DetailedChargeStateComplete:
			return "Complete", true
		case protos.DetailedChargeStateValue_DetailedChargeStateStopped:
			return "Stopped", true
		}
	case *protos.Value_ChargingValue:
		switch tv.ChargingValue {
		case protos.ChargingState_ChargeStateDisconnected:
			return "Disconnected", true
		case protos.ChargingState_ChargeStateNoPower:
			return "NoPower", true
		case protos.ChargingState_ChargeStateStarting:
			return "Starting", true
		case protos.ChargingState_ChargeStateCharging:
			return "Charging", true
		case protos.ChargingState_ChargeStateComplete:
			return "Complete", true
		case protos.ChargingState_ChargeStateStopped:
			return "Stopped", true
		}
	case *protos.Value_StringValue:
		raw := strings.TrimSpace(tv.StringValue)
		lower := strings.ToLower(raw)
		switch {
		case strings.Contains(lower, "disconnected"):
			return "Disconnected", true
		case strings.Contains(lower, "nopower"):
			return "NoPower", true
		case strings.Contains(lower, "starting"):
			return "Starting", true
		case strings.Contains(lower, "charging"):
			return "Charging", true
		case strings.Contains(lower, "complete"):
			return "Complete", true
		case strings.Contains(lower, "stopped"):
			return "Stopped", true
		}
	}
	return "", false
}

func asFastChargerType(v *protos.Value) (string, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_FastChargerValue:
		switch tv.FastChargerValue {
		case protos.FastCharger_FastChargerSupercharger:
			return "Tesla", true
		case protos.FastCharger_FastChargerCombo:
			return "CCS", true
		case protos.FastCharger_FastChargerCHAdeMO:
			return "CHAdeMO", true
		case protos.FastCharger_FastChargerGB:
			return "GB", true
		case protos.FastCharger_FastChargerACSingleWireCAN:
			return "ACSingleWireCAN", true
		case protos.FastCharger_FastChargerOther:
			return "Other", true
		default:
			return "<invalid>", true
		}
	case *protos.Value_StringValue:
		s := strings.TrimPrefix(strings.TrimSpace(tv.StringValue), "FastCharger")
		if s == "" || s == "Unknown" || s == "SNA" {
			return "<invalid>", true
		}
		return s, true
	}
	return "", false
}

func asChargePortLatch(v *protos.Value) (string, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_ChargePortLatchValue:
		switch tv.ChargePortLatchValue {
		case protos.ChargePortLatchValue_ChargePortLatchEngaged:
			return "Engaged", true
		case protos.ChargePortLatchValue_ChargePortLatchDisengaged:
			return "Disengaged", true
		case protos.ChargePortLatchValue_ChargePortLatchBlocking:
			return "Blocking", true
		default:
			return "SNA", true
		}
	case *protos.Value_StringValue:
		s := strings.TrimPrefix(strings.TrimSpace(tv.StringValue), "ChargePortLatch")
		if s != "" {
			return s, true
		}
	}
	return "", false
}

func asHvacOn(v *protos.Value) (bool, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_HvacPowerValue:
		switch tv.HvacPowerValue {
		case protos.HvacPowerState_HvacPowerStateOff:
			return false, true
		case protos.HvacPowerState_HvacPowerStateOn,
			protos.HvacPowerState_HvacPowerStatePrecondition,
			protos.HvacPowerState_HvacPowerStateOverheatProtect:
			return true, true
		}
	case *protos.Value_BooleanValue:
		return tv.BooleanValue, true
	case *protos.Value_StringValue:
		lower := strings.ToLower(strings.TrimSpace(tv.StringValue))
		if strings.Contains(lower, "off") {
			return false, true
		}
		if strings.Contains(lower, "on") || strings.Contains(lower, "precondition") || strings.Contains(lower, "overheat") {
			return true, true
		}
	}
	return false, false
}

func asSentryOn(v *protos.Value) (bool, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_SentryModeStateValue:
		switch tv.SentryModeStateValue {
		case protos.SentryModeState_SentryModeStateOff:
			return false, true
		case protos.SentryModeState_SentryModeStateIdle,
			protos.SentryModeState_SentryModeStateArmed,
			protos.SentryModeState_SentryModeStateAware,
			protos.SentryModeState_SentryModeStatePanic,
			protos.SentryModeState_SentryModeStateQuiet:
			return true, true
		}
	default:
		return asBool(v)
	}
	return false, false
}

func asDoors(v *protos.Value) (*DoorsSnapshot, bool) {
	if tv, ok := v.GetValue().(*protos.Value_DoorValue); ok && tv.DoorValue != nil {
		d := tv.DoorValue
		return &DoorsSnapshot{
			DriverFront:    d.GetDriverFront(),
			DriverRear:     d.GetDriverRear(),
			PassengerFront: d.GetPassengerFront(),
			PassengerRear:  d.GetPassengerRear(),
			TrunkFront:     d.GetTrunkFront(),
			TrunkRear:      d.GetTrunkRear(),
		}, true
	}
	return nil, false
}

func asWindowOpen(v *protos.Value) (bool, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_WindowStateValue:
		switch tv.WindowStateValue {
		case protos.WindowState_WindowStateClosed:
			return false, true
		case protos.WindowState_WindowStatePartiallyOpen, protos.WindowState_WindowStateOpened:
			return true, true
		}
	case *protos.Value_StringValue:
		lower := strings.ToLower(strings.TrimSpace(tv.StringValue))
		if strings.Contains(lower, "closed") {
			return false, true
		}
		if strings.Contains(lower, "open") {
			return true, true
		}
	}
	return false, false
}

func asCarType(v *protos.Value) (string, bool) {
	switch tv := v.GetValue().(type) {
	case *protos.Value_CarTypeValue:
		switch tv.CarTypeValue {
		case protos.CarTypeValue_CarTypeModelS:
			return "models", true
		case protos.CarTypeValue_CarTypeModelX:
			return "modelx", true
		case protos.CarTypeValue_CarTypeModel3:
			return "model3", true
		case protos.CarTypeValue_CarTypeModelY:
			return "modely", true
		case protos.CarTypeValue_CarTypeCybertruck:
			return "cybertruck", true
		}
	case *protos.Value_StringValue:
		s := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(tv.StringValue), "CarType"))
		if s != "" && s != "unknown" {
			return s, true
		}
	}
	return "", false
}
