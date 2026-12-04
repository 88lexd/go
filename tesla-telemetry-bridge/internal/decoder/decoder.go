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

// TelemetryUpdate contains the subset of Fleet Telemetry fields relevant to
// TeslaMate's legacy streaming protocol. Nil pointers mean the field was not
// present in this particular telemetry batch and should retain its prior value.
type TelemetryUpdate struct {
	VIN       string
	Timestamp time.Time

	Speed           *float64 // mph
	Odometer        *float64 // miles
	BatteryLevel    *float64 // % (user-facing displayed level)
	Soc             *float64 // % (BMS state of charge)
	Latitude        *float64 // decimal degrees
	Longitude       *float64 // decimal degrees
	Heading         *float64 // degrees
	ShiftState      *string  // "P", "R", "N", "D", or "" (explicitly cleared)
	RatedRange      *float64 // miles
	IdealRange      *float64 // miles
	EstRange        *float64 // miles
	PackVoltage     *float64 // volts
	PackCurrent     *float64 // amps
	ACChargingPower *float64 // kW
	DCChargingPower *float64 // kW
}

// IsVehicleTopic returns true if the ZMQ topic carries vehicle telemetry ("V")
// records emitted by teslamotors/fleet-telemetry (e.g. "tesla_V" or "V").
// Non-vehicle topics such as *_alerts, *_errors, and *_connectivity return false.
func IsVehicleTopic(topic string) bool {
	if topic == "" || topic == "V" {
		return true
	}
	return strings.HasSuffix(topic, "_V")
}

// DecodePayload unmarshals a fleet-telemetry ZMQ payload into a protos.Payload.
// It automatically supports both default binary Protobuf (transmit_decoded_records=false)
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

		// Handle explicitly invalidated fields.
		if isInvalid(val) {
			if datum.GetKey() == protos.Field_Gear {
				empty := ""
				u.ShiftState = &empty
			}
			continue
		}

		switch datum.GetKey() {
		case protos.Field_VehicleSpeed:
			if f, ok := asFloat64(val); ok {
				u.Speed = &f
			}
		case protos.Field_Odometer:
			if f, ok := asFloat64(val); ok {
				u.Odometer = &f
			}
		case protos.Field_BatteryLevel:
			if f, ok := asFloat64(val); ok {
				u.BatteryLevel = &f
			}
		case protos.Field_Soc:
			if f, ok := asFloat64(val); ok {
				u.Soc = &f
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
		case protos.Field_PackVoltage:
			if f, ok := asFloat64(val); ok {
				u.PackVoltage = &f
			}
		case protos.Field_PackCurrent:
			if f, ok := asFloat64(val); ok {
				u.PackCurrent = &f
			}
		case protos.Field_ACChargingPower:
			if f, ok := asFloat64(val); ok {
				u.ACChargingPower = &f
			}
		case protos.Field_DCChargingPower:
			if f, ok := asFloat64(val); ok {
				u.DCChargingPower = &f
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

// asFloat64 extracts a numeric value regardless of whether the vehicle sent it
// as a typed numeric field or as a legacy string_value.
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

// parseLocationString parses "(37.412374 N, 122.145867 W)" into signed decimal degrees.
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
