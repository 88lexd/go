package decoder

import (
	"testing"
	"time"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestIsVehicleTopic(t *testing.T) {
	cases := []struct {
		topic string
		want  bool
	}{
		{"", true},
		{"V", true},
		{"tesla_V", true},
		{"my_namespace_V", true},
		{"tesla_alerts", false},
		{"tesla_errors", false},
		{"tesla_connectivity", false},
	}

	for _, tc := range cases {
		if got := IsVehicleTopic(tc.topic); got != tc.want {
			t.Errorf("IsVehicleTopic(%q) = %v, want %v", tc.topic, got, tc.want)
		}
	}
}

func TestDecodeAndExtractProtobuf(t *testing.T) {
	ts := time.Date(2026, 12, 4, 11, 0, 0, 0, time.UTC)
	orig := &protos.Payload{
		Vin:       "5YJ3E1EA1NF000001",
		CreatedAt: timestamppb.New(ts),
		Data: []*protos.Datum{
			{Key: protos.Field_VehicleSpeed, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: 62.4}}},
			{Key: protos.Field_Odometer, Value: &protos.Value{Value: &protos.Value_StringValue{StringValue: "12345.67"}}},
			{Key: protos.Field_BatteryLevel, Value: &protos.Value{Value: &protos.Value_IntValue{IntValue: 78}}},
			{Key: protos.Field_Location, Value: &protos.Value{Value: &protos.Value_LocationValue{
				LocationValue: &protos.LocationValue{Latitude: -33.8688, Longitude: 151.2093},
			}}},
			{Key: protos.Field_GpsHeading, Value: &protos.Value{Value: &protos.Value_DoubleValue{DoubleValue: 185.2}}},
			{Key: protos.Field_Gear, Value: &protos.Value{Value: &protos.Value_ShiftStateValue{ShiftStateValue: protos.ShiftState_ShiftStateD}}},
			{Key: protos.Field_RatedRange, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: 245.5}}},
			{Key: protos.Field_EstBatteryRange, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: 230.1}}},
			{Key: protos.Field_PackVoltage, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: 380.0}}},
			{Key: protos.Field_PackCurrent, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: 50.0}}},
		},
	}

	raw, err := proto.Marshal(orig)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}

	decoded, err := DecodePayload(raw)
	if err != nil {
		t.Fatalf("DecodePayload(protobuf): %v", err)
	}

	u, err := ExtractUpdate(decoded)
	if err != nil {
		t.Fatalf("ExtractUpdate: %v", err)
	}

	if u.VIN != "5YJ3E1EA1NF000001" {
		t.Fatalf("VIN = %q, want 5YJ3E1EA1NF000001", u.VIN)
	}
	if !u.Timestamp.Equal(ts) {
		t.Errorf("Timestamp = %v, want %v", u.Timestamp, ts)
	}
	if u.Speed == nil || *u.Speed < 62.3 || *u.Speed > 62.5 {
		t.Errorf("Speed = %v, want ~62.4", u.Speed)
	}
	if u.Odometer == nil || *u.Odometer != 12345.67 {
		t.Errorf("Odometer = %v, want 12345.67", u.Odometer)
	}
	if u.BatteryLevel == nil || *u.BatteryLevel != 78 {
		t.Errorf("BatteryLevel = %v, want 78", u.BatteryLevel)
	}
	if u.Latitude == nil || *u.Latitude != -33.8688 || u.Longitude == nil || *u.Longitude != 151.2093 {
		t.Errorf("Location = (%v, %v), want (-33.8688, 151.2093)", u.Latitude, u.Longitude)
	}
	if u.ShiftState == nil || *u.ShiftState != "D" {
		t.Errorf("ShiftState = %v, want D", u.ShiftState)
	}
}

func TestDecodeAndExtractProtoJSON(t *testing.T) {
	orig := &protos.Payload{
		Vin:       "LRW3E7FA9PC000002",
		CreatedAt: timestamppb.New(time.UnixMilli(1764846000000).UTC()),
		Data: []*protos.Datum{
			{Key: protos.Field_Location, Value: &protos.Value{Value: &protos.Value_StringValue{StringValue: "(33.868800 S, 151.209300 E)"}}},
			{Key: protos.Field_Gear, Value: &protos.Value{Value: &protos.Value_StringValue{StringValue: "ShiftStateP"}}},
			{Key: protos.Field_Soc, Value: &protos.Value{Value: &protos.Value_StringValue{StringValue: "82.5"}}},
		},
	}

	raw, err := (protojson.MarshalOptions{UseEnumNumbers: false}).Marshal(orig)
	if err != nil {
		t.Fatalf("protojson.Marshal: %v", err)
	}

	decoded, err := DecodePayload(raw)
	if err != nil {
		t.Fatalf("DecodePayload(json): %v", err)
	}

	u, err := ExtractUpdate(decoded)
	if err != nil {
		t.Fatalf("ExtractUpdate: %v", err)
	}

	if u.VIN != "LRW3E7FA9PC000002" {
		t.Fatalf("VIN = %q", u.VIN)
	}
	if u.Latitude == nil || *u.Latitude != -33.8688 || u.Longitude == nil || *u.Longitude != 151.2093 {
		t.Errorf("Location = (%v, %v), want (-33.8688, 151.2093)", u.Latitude, u.Longitude)
	}
	if u.ShiftState == nil || *u.ShiftState != "P" {
		t.Errorf("ShiftState = %v, want P", u.ShiftState)
	}
	if u.Soc == nil || *u.Soc != 82.5 {
		t.Errorf("Soc = %v, want 82.5", u.Soc)
	}
}
