package decoder

import (
	"testing"
	"time"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTopicMatchers(t *testing.T) {
	vehicleCases := []struct {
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
	for _, tc := range vehicleCases {
		if got := IsVehicleTopic(tc.topic); got != tc.want {
			t.Errorf("IsVehicleTopic(%q) = %v, want %v", tc.topic, got, tc.want)
		}
	}

	connCases := []struct {
		topic string
		want  bool
	}{
		{"connectivity", true},
		{"tesla_connectivity", true},
		{"tesla_V", false},
		{"tesla_alerts", false},
	}
	for _, tc := range connCases {
		if got := IsConnectivityTopic(tc.topic); got != tc.want {
			t.Errorf("IsConnectivityTopic(%q) = %v, want %v", tc.topic, got, tc.want)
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
			{Key: protos.Field_PackCurrent, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: -50.0}}},
			{Key: protos.Field_DetailedChargeState, Value: &protos.Value{Value: &protos.Value_DetailedChargeStateValue{DetailedChargeStateValue: protos.DetailedChargeStateValue_DetailedChargeStateCharging}}},
			{Key: protos.Field_HvacPower, Value: &protos.Value{Value: &protos.Value_HvacPowerValue{HvacPowerValue: protos.HvacPowerState_HvacPowerStateOn}}},
			{Key: protos.Field_Locked, Value: &protos.Value{Value: &protos.Value_BooleanValue{BooleanValue: true}}},
			{Key: protos.Field_DoorState, Value: &protos.Value{Value: &protos.Value_DoorValue{DoorValue: &protos.Doors{DriverFront: true}}}},
			{Key: protos.Field_CarType, Value: &protos.Value{Value: &protos.Value_CarTypeValue{CarTypeValue: protos.CarTypeValue_CarTypeModelY}}},
			{Key: protos.Field_VehicleName, Value: &protos.Value{Value: &protos.Value_StringValue{StringValue: "Model Y"}}},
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
		t.Fatalf("VIN = %q", u.VIN)
	}
	if !u.Timestamp.Equal(ts) {
		t.Errorf("Timestamp = %v, want %v", u.Timestamp, ts)
	}
	if u.ChargingState == nil || *u.ChargingState != "Charging" {
		t.Errorf("ChargingState = %v, want Charging", u.ChargingState)
	}
	if u.IsClimateOn == nil || !*u.IsClimateOn {
		t.Errorf("IsClimateOn = %v, want true", u.IsClimateOn)
	}
	if u.Doors == nil || !u.Doors.DriverFront || u.Doors.TrunkRear {
		t.Errorf("Doors = %+v", u.Doors)
	}
	if u.CarType == nil || *u.CarType != "modely" {
		t.Errorf("CarType = %v, want modely", u.CarType)
	}
	if u.VehicleName == nil || *u.VehicleName != "Model Y" {
		t.Errorf("VehicleName = %v, want Model Y", u.VehicleName)
	}
}

func TestDecodeConnectivityProtobufAndJSON(t *testing.T) {
	ts := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	msg := &protos.VehicleConnectivity{
		Vin:       "5YJ3E1EA1NF000001",
		Status:    protos.ConnectivityEvent_DISCONNECTED,
		CreatedAt: timestamppb.New(ts),
	}

	bin, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	u, err := DecodeConnectivity(bin)
	if err != nil {
		t.Fatalf("DecodeConnectivity(bin): %v", err)
	}
	if u.VIN != "5YJ3E1EA1NF000001" || u.Connected {
		t.Fatalf("unexpected connectivity update: %+v", u)
	}

	js, err := (protojson.MarshalOptions{}).Marshal(&protos.VehicleConnectivity{
		Vin:       "5YJ3E1EA1NF000001",
		Status:    protos.ConnectivityEvent_CONNECTED,
		CreatedAt: timestamppb.New(ts),
	})
	if err != nil {
		t.Fatalf("protojson.Marshal: %v", err)
	}
	u2, err := DecodeConnectivity(js)
	if err != nil {
		t.Fatalf("DecodeConnectivity(json): %v", err)
	}
	if !u2.Connected {
		t.Fatalf("expected Connected=true, got %+v", u2)
	}
}
