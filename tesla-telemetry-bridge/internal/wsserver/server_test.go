package wsserver

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

func TestWebSocketStreamingProtocol(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := state.NewHub(0, false)
	srv := New(hub, staticReadiness{connected: true, endpoint: "tcp://test:5555"}, "", 30, 0, logger)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Verify healthz & readyz.
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: err=%v status=%v", err, resp)
	}
	_ = resp.Body.Close()

	resp, err = http.Get(ts.URL + "/readyz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz failed: err=%v status=%v", err, resp)
	}
	_ = resp.Body.Close()

	// Connect like TeslaMate does to /streaming/.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/streaming/"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("websocket dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// 1. Expect control:hello.
	var hello helloMessage
	if err := conn.ReadJSON(&hello); err != nil {
		t.Fatalf("read control:hello: %v", err)
	}
	if hello.MsgType != "control:hello" || hello.ConnectionTimeout != 30 {
		t.Fatalf("unexpected hello: %+v", hello)
	}

	// 2. Send TeslaMate's data:subscribe_oauth.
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

	// Give server a moment to register subscription.
	time.Sleep(25 * time.Millisecond)

	// 3. Push a telemetry update into the hub.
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

	// 4. Read data:update.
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

	// Start an ephemeral local ZMQ PUB socket mimicking teslamotors/fleet-telemetry.
	pub := zmq4.NewPub(ctx)
	defer func() { _ = pub.Close() }()
	if err := pub.Listen("tcp://127.0.0.1:0"); err != nil {
		t.Fatalf("zmq pub listen: %v", err)
	}
	endpoint := "tcp://" + pub.Addr().String()

	hub := state.NewHub(0, false)
	sub := zmqsub.New(endpoint, "", 100*time.Millisecond, 500*time.Millisecond, hub, logger)
	go sub.Run(ctx)

	// Wait for ZMQ subscriber to connect.
	deadline := time.Now().Add(3 * time.Second)
	for !sub.Connected() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !sub.Connected() {
		t.Fatal("zmq subscriber did not connect in time")
	}

	// Start WebSocket server and subscribe.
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

	// Publish a protobuf Payload over ZMQ just like fleet-telemetry does ([topic, bytes]).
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

	// ZMQ PUB/SUB slow-joiner: publish a few times until the WS client receives it.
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
