package wsserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/decoder"
	"github.com/88lexd/tesla-telemetry-bridge/internal/state"
	"github.com/88lexd/tesla-telemetry-bridge/internal/zmqsub"
	"github.com/go-zeromq/zmq4"
	"github.com/gorilla/websocket"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type staticReadiness struct {
	connected bool
	endpoint  string
}

func (r staticReadiness) Connected() bool  { return r.connected }
func (r staticReadiness) Endpoint() string { return r.endpoint }

func TestLocalAuthAndRestAPI(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := state.NewHubWithOptions(state.Options{
		SleepGracePeriod: 10 * time.Millisecond,
		Logger:           logger,
	})
	srv := New(hub, staticReadiness{connected: true, endpoint: "tcp://test:5555"}, "", 30, 0, logger)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. POST /oauth2/v3/token returns valid 3-part JWT.
	resp, err := http.Post(ts.URL+"/oauth2/v3/token", "application/json", strings.NewReader(`{"grant_type":"refresh_token"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /oauth2/v3/token failed: err=%v status=%v", err, resp)
	}
	var tokResp map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&tokResp); err != nil {
		t.Fatalf("decode token response: %v", err)
	}
	_ = resp.Body.Close()
	jwt, _ := tokResp["access_token"].(string)
	jwtParts := strings.Split(jwt, ".")
	if len(jwtParts) != 3 {
		t.Fatalf("expected 3-part JWT access_token, got %q", jwt)
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(jwtParts[1])
	if err != nil {
		t.Fatalf("decode JWT payload: %v", err)
	}
	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		t.Fatalf("unmarshal JWT claims: %v", err)
	}
	iss, _ := claims["iss"].(string)
	parsedIss, err := url.Parse(iss)
	if err != nil || parsedIss.Host == "" {
		t.Fatalf("JWT iss claim %q must be a URL with a host for TeslaApi.Auth.region/1", iss)
	}

	// 2. Push telemetry for a vehicle, verify GET /api/1/vehicles and /vehicle_data.
	vin := "5YJ3E1EA1NF000001"
	speed := 50.0
	odo := 4321.5
	batt := 77.0
	gear := "D"
	name := "Blue Lightning"
	hub.Apply(decoder.TelemetryUpdate{
		VIN:          vin,
		Timestamp:    time.Now().UTC(),
		Speed:        &speed,
		Odometer:     &odo,
		BatteryLevel: &batt,
		ShiftState:   &gear,
		VehicleName:  &name,
	})

	// 2b. Verify GET /api/1/products (used by TeslaMate 4.x) returns the same vehicle list.
	prodResp, err := http.Get(ts.URL + "/api/1/products")
	if err != nil || prodResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/1/products failed: err=%v status=%v", err, prodResp)
	}
	_ = prodResp.Body.Close()

	resp, err = http.Get(ts.URL + "/api/1/vehicles")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/1/vehicles failed: err=%v status=%v", err, resp)
	}
	var listResp struct {
		Response []struct {
			ID          int64  `json:"id"`
			VIN         string `json:"vin"`
			DisplayName string `json:"display_name"`
			State       string `json:"state"`
		} `json:"response"`
		Count int `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listResp); err != nil {
		t.Fatalf("decode /api/1/vehicles: %v", err)
	}
	_ = resp.Body.Close()

	if listResp.Count != 1 || listResp.Response[0].VIN != vin || listResp.Response[0].State != "online" {
		t.Fatalf("unexpected vehicles response: %+v", listResp)
	}
	vehID := listResp.Response[0].ID

	// 3. GET /api/1/vehicles/{id}/vehicle_data
	resp, err = http.Get(fmt.Sprintf("%s/api/1/vehicles/%d/vehicle_data", ts.URL, vehID))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET vehicle_data failed: err=%v status=%v", err, resp)
	}
	var vdResp map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&vdResp); err != nil {
		t.Fatalf("decode vehicle_data: %v", err)
	}
	_ = resp.Body.Close()
	inner := vdResp["response"].(map[string]any)
	chargeState := inner["charge_state"].(map[string]any)
	driveState := inner["drive_state"].(map[string]any)
	if chargeState["battery_level"].(float64) != 77 || driveState["speed"].(float64) != 50 {
		t.Fatalf("unexpected vehicle_data: charge=%v drive=%v", chargeState, driveState)
	}

	// 4. Mark parked + disconnected -> after grace period, vehicle_data returns 408.
	parked := "P"
	zero := 0.0
	hub.Apply(decoder.TelemetryUpdate{VIN: vin, Timestamp: time.Now().UTC(), ShiftState: &parked, Speed: &zero})
	hub.ApplyConnectivity(decoder.ConnectivityUpdate{
		VIN:       vin,
		Connected: false,
		Timestamp: time.Now().UTC().Add(-time.Second),
	})
	resp, err = http.Get(fmt.Sprintf("%s/api/1/vehicles/%d/vehicle_data", ts.URL, vehID))
	if err != nil {
		t.Fatalf("GET vehicle_data (asleep) err: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("expected 408 when asleep, got %d", resp.StatusCode)
	}

	// 5. GET / serves the HTML dashboard; unknown path returns 404.
	dashResp, err := http.Get(ts.URL + "/")
	if err != nil || dashResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / failed: err=%v status=%v", err, dashResp)
	}
	dashBody, _ := io.ReadAll(dashResp.Body)
	_ = dashResp.Body.Close()
	if !strings.Contains(dashResp.Header.Get("Content-Type"), "text/html") || !strings.Contains(string(dashBody), "Tesla Telemetry Bridge") {
		t.Fatalf("unexpected dashboard response: ct=%q", dashResp.Header.Get("Content-Type"))
	}

	notFoundResp, err := http.Get(ts.URL + "/does-not-exist")
	if err != nil || notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown path, got err=%v status=%v", err, notFoundResp)
	}
	_ = notFoundResp.Body.Close()

	// 6. GET /debug/state still returns the cached vehicle snapshot even while asleep!
	dbgResp, err := http.Get(ts.URL + "/debug/state")
	if err != nil || dbgResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /debug/state failed: err=%v status=%v", err, dbgResp)
	}
	var dbgData struct {
		ZMQConnected bool `json:"zmq_connected"`
		Vehicles     []struct {
			VIN   string `json:"vin"`
			State string `json:"state"`
		} `json:"vehicles"`
	}
	if err := json.NewDecoder(dbgResp.Body).Decode(&dbgData); err != nil {
		t.Fatalf("decode /debug/state: %v", err)
	}
	_ = dbgResp.Body.Close()
	if !dbgData.ZMQConnected || len(dbgData.Vehicles) != 1 || dbgData.Vehicles[0].VIN != vin || dbgData.Vehicles[0].State != "asleep" {
		t.Fatalf("unexpected /debug/state payload: %+v", dbgData)
	}

	// 7. GET /metrics exposes Prometheus metrics.
	metResp, err := http.Get(ts.URL + "/metrics")
	if err != nil || metResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics failed: err=%v status=%v", err, metResp)
	}
	metBody, _ := io.ReadAll(metResp.Body)
	_ = metResp.Body.Close()
	metText := string(metBody)
	for _, want := range []string{
		"tesla_bridge_up 1",
		"tesla_bridge_zmq_connected 1",
		fmt.Sprintf(`tesla_bridge_vehicle_online{vin="%s"} 0`, vin),
		fmt.Sprintf(`tesla_bridge_vehicle_battery_level_percent{vin="%s"} 77.00`, vin),
	} {
		if !strings.Contains(metText, want) {
			t.Fatalf("missing metric %q in /metrics:\n%s", want, metText)
		}
	}
}

func TestWebSocketStreamingProtocol(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := state.NewHub(0, false)
	srv := New(hub, staticReadiness{connected: true, endpoint: "tcp://test:5555"}, "", 30, 0, logger)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: err=%v status=%v", err, resp)
	}
	_ = resp.Body.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/streaming/"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("websocket dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var hello helloMessage
	if err := conn.ReadJSON(&hello); err != nil {
		t.Fatalf("read control:hello: %v", err)
	}
	if hello.MsgType != "control:hello" || hello.ConnectionTimeout != 30 {
		t.Fatalf("unexpected hello: %+v", hello)
	}

	vin := "5YJ3E1EA1NF000001"
	subMsg := clientMessage{
		MsgType: "data:subscribe_oauth",
		Token:   "any-teslamate-token",
		Value:   "speed,odometer,soc,shift_state",
		Tag:     vin,
	}
	if err := conn.WriteJSON(subMsg); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
	time.Sleep(25 * time.Millisecond)

	speed := 55.0
	odo := 1000.25
	soc := 81.0
	gear := "D"
	hub.Apply(decoder.TelemetryUpdate{
		VIN:          vin,
		Timestamp:    time.UnixMilli(1764846000000).UTC(),
		Speed:        &speed,
		Odometer:     &odo,
		BatteryLevel: &soc,
		ShiftState:   &gear,
	})

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var update updateMessage
	if err := conn.ReadJSON(&update); err != nil {
		t.Fatalf("read data:update: %v", err)
	}
	if update.MsgType != "data:update" || update.Tag != vin {
		t.Fatalf("unexpected update header: %+v", update)
	}
	wantVal := "1764846000000,55,1000.25,81,D"
	if update.Value != wantVal {
		t.Fatalf("update.Value = %q, want %q", update.Value, wantVal)
	}
}

func TestEndToEndZMQToWebSocket(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pub := zmq4.NewPub(ctx)
	defer func() { _ = pub.Close() }()
	if err := pub.Listen("tcp://127.0.0.1:0"); err != nil {
		t.Fatalf("zmq pub listen: %v", err)
	}
	endpoint := "tcp://" + pub.Addr().String()

	hub := state.NewHub(0, false)
	sub := zmqsub.New(endpoint, "", 100*time.Millisecond, 500*time.Millisecond, hub, logger)
	go sub.Run(ctx)

	deadline := time.Now().Add(3 * time.Second)
	for !sub.Connected() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !sub.Connected() {
		t.Fatal("zmq subscriber did not connect in time")
	}

	srv := New(hub, sub, "", 30, 0, logger)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/streaming/"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("websocket dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var hello helloMessage
	if err := conn.ReadJSON(&hello); err != nil {
		t.Fatalf("read hello: %v", err)
	}

	vin := "LRW3E7FA9PC999999"
	if err := conn.WriteJSON(clientMessage{
		MsgType: "data:subscribe_oauth",
		Token:   "tok",
		Value:   "speed,soc,shift_state",
		Tag:     vin,
	}); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}

	payload := &protos.Payload{
		Vin:       vin,
		CreatedAt: timestamppb.New(time.UnixMilli(1764846123000).UTC()),
		Data: []*protos.Datum{
			{Key: protos.Field_VehicleSpeed, Value: &protos.Value{Value: &protos.Value_FloatValue{FloatValue: 42.0}}},
			{Key: protos.Field_BatteryLevel, Value: &protos.Value{Value: &protos.Value_IntValue{IntValue: 90}}},
			{Key: protos.Field_Gear, Value: &protos.Value{Value: &protos.Value_ShiftStateValue{ShiftStateValue: protos.ShiftState_ShiftStateD}}},
		},
	}
	raw, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}

	received := make(chan updateMessage, 1)
	go func() {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var msg updateMessage
		if err := conn.ReadJSON(&msg); err == nil {
			received <- msg
		}
	}()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(3 * time.Second)
	var got updateMessage
	for {
		select {
		case got = <-received:
			goto verify
		case <-ticker.C:
			_ = pub.Send(zmq4.NewMsgFrom([]byte("tesla_V"), raw))
		case <-timeout:
			t.Fatal("timed out waiting for end-to-end ZMQ -> WebSocket update")
		}
	}

verify:
	if got.Tag != vin || got.Value != "1764846123000,42,90,D" {
		b, _ := json.Marshal(got)
		t.Fatalf("unexpected end-to-end update: %s", string(b))
	}
}
