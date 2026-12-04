package wsserver

import (
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/state"
	"github.com/gorilla/websocket"
)

//go:embed dashboard.html
var dashboardHTML []byte

// ReadinessProvider reports whether upstream ZMQ connectivity is active.
type ReadinessProvider interface {
	Connected() bool
	Endpoint() string
}

// Server serves:
//   - TeslaMate's legacy WebSocket streaming protocol (/streaming/)
//   - Local Tesla Fleet/Owner REST API (/api/1/vehicles, /api/1/vehicles/{id}, /api/1/vehicles/{id}/vehicle_data)
//   - Local OAuth token endpoint (/oauth2/v3/token, /token)
//   - Kubernetes probes & diagnostics (/healthz, /readyz, /status)
type Server struct {
	hub               *state.Hub
	readiness         ReadinessProvider
	authToken         string
	connectionTimeout int
	heartbeatInterval time.Duration
	startedAt         time.Time
	logger            *slog.Logger
	upgrader          websocket.Upgrader
}

// New creates a new WebSocket & HTTP server.
func New(
	hub *state.Hub,
	readiness ReadinessProvider,
	authToken string,
	connectionTimeout int,
	heartbeatInterval time.Duration,
	logger *slog.Logger,
) *Server {
	return &Server{
		hub:               hub,
		readiness:         readiness,
		authToken:         authToken,
		connectionTimeout: connectionTimeout,
		heartbeatInterval: heartbeatInterval,
		startedAt:         time.Now().UTC(),
		logger:            logger,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			// Cluster-internal WebSocket clients (e.g. TeslaMate) do not send browser Origin headers.
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
}

// Handler returns the HTTP mux for all bridge endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	// Legacy streaming WebSocket
	mux.HandleFunc("/streaming/", s.handleStreaming)
	mux.HandleFunc("/streaming", s.handleStreaming)

	// Local OAuth token endpoints (TESLA_AUTH_HOST + TESLA_AUTH_PATH=/oauth2/v3)
	mux.HandleFunc("/oauth2/v3/token", s.handleOAuthToken)
	mux.HandleFunc("/oauth/token", s.handleOAuthToken)
	mux.HandleFunc("/token", s.handleLocalTokenHelper)

	// Local Tesla REST API endpoints (TESLA_API_HOST)
	mux.HandleFunc("/api/1/products", s.handleVehicles)
	mux.HandleFunc("/api/1/vehicles", s.handleVehicles)
	mux.HandleFunc("/api/1/vehicles/", s.handleVehicleSubpath)

	// Health, diagnostics, Prometheus metrics & built-in HTML status dashboard
	mux.HandleFunc("/", s.handleDashboard)
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/debug/state", s.handleDebugState)
	mux.HandleFunc("/metrics", s.handleMetrics)
	return mux
}

// --- Local OAuth / JWT Token Endpoints ---

func buildLocalJWT(ttl time.Duration) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	now := time.Now().UTC()
	// "iss" MUST be a full URL with host (e.g. https://auth.tesla.com/...) because
	// TeslaMate's TeslaApi.Auth.region/1 parses URI.parse(iss).host and splits on ".".
	claims, _ := json.Marshal(map[string]any{
		"sub":     "teslamate-local-bridge",
		"iss":     "https://auth.tesla.com/oauth2/v3/nts",
		"ou_code": "NA",
		"scp":     []string{"openid", "offline_access", "vehicle_device_data", "vehicle_location"},
		"iat":     now.Unix(),
		"exp":     now.Add(ttl).Unix(),
	})
	payload := base64.RawURLEncoding.EncodeToString(claims)
	return header + "." + payload + ".local-bridge-signature"
}

func (s *Server) handleOAuthToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	jwt := buildLocalJWT(8 * time.Hour)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  jwt,
		"id_token":      jwt,
		"refresh_token": "NA_local-telemetry-bridge-refresh-token",
		"expires_in":    28800,
		"created_at":    time.Now().UTC().Unix(),
		"token_type":    "Bearer",
	})
}

func (s *Server) handleLocalTokenHelper(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  buildLocalJWT(365 * 24 * time.Hour),
		"refresh_token": "NA_local-telemetry-bridge-refresh-token",
		"note":          "Paste these into http://teslamate.home Sign In when using TESLA_API_HOST + TESLA_AUTH_HOST.",
	})
}

// --- Local Tesla REST API Endpoints (/api/1/vehicles...) ---

func (s *Server) handleVehicles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	now := time.Now().UTC()
	grace := s.hub.SleepGracePeriod()
	snaps := s.hub.ListVehicles()

	list := make([]map[string]any, 0, len(snaps))
	for _, snap := range snaps {
		list = append(list, buildVehicleSummary(snap, now, grace))
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"response": list,
		"count":    len(list),
	})
}

func (s *Server) handleVehicleSubpath(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/1/vehicles/")
	trimmed = strings.TrimSuffix(trimmed, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}

	idOrVIN := parts[0]
	snap, ok := s.hub.GetVehicle(idOrVIN)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": nil,
			"error":    "not_found",
		})
		return
	}

	now := time.Now().UTC()
	grace := s.hub.SleepGracePeriod()

	// GET /api/1/vehicles/{id}
	if len(parts) == 1 {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": buildVehicleSummary(snap, now, grace),
		})
		return
	}

	// GET /api/1/vehicles/{id}/vehicle_data
	if len(parts) == 2 && parts[1] == "vehicle_data" {
		if snap.EffectiveState(now, grace) != "online" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusRequestTimeout)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"response": nil,
				"error":    "vehicle unavailable: {:error, :vehicle_unavailable}",
			})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": buildVehicleData(snap, now, grace),
		})
		return
	}

	http.NotFound(w, r)
}

func buildVehicleSummary(snap state.VehicleSnapshot, now time.Time, grace time.Duration) map[string]any {
	return map[string]any{
		"id":           snap.ID,
		"vehicle_id":   snap.ID,
		"vin":          snap.VIN,
		"display_name": snap.DisplayName(),
		"state":        snap.EffectiveState(now, grace),
		"in_service":   false,
		"api_version":  80,
	}
}

func buildVehicleData(snap state.VehicleSnapshot, now time.Time, grace time.Duration) map[string]any {
	ts := snap.UpdatedAt
	if ts.IsZero() {
		ts = now
	}

	chargingState := "Disconnected"
	if snap.ChargingState != nil && *snap.ChargingState != "" {
		chargingState = *snap.ChargingState
	}

	fastChargerType := "<invalid>"
	if snap.FastChargerType != nil && *snap.FastChargerType != "" {
		fastChargerType = *snap.FastChargerType
	}

	chargePortLatch := "SNA"
	if snap.ChargePortLatch != nil && *snap.ChargePortLatch != "" {
		chargePortLatch = *snap.ChargePortLatch
	}

	var powerInt *int
	if kw, ok := snap.PowerKW(); ok {
		v := int(math.Round(kw))
		powerInt = &v
	}

	var shiftState any
	if snap.ShiftState != nil && *snap.ShiftState != "" {
		shiftState = *snap.ShiftState
	}

	var df, dr, pf, pr, ft, rt int
	if snap.Doors != nil {
		df = boolToInt(snap.Doors.DriverFront)
		dr = boolToInt(snap.Doors.DriverRear)
		pf = boolToInt(snap.Doors.PassengerFront)
		pr = boolToInt(snap.Doors.PassengerRear)
		ft = boolToInt(snap.Doors.TrunkFront)
		rt = boolToInt(snap.Doors.TrunkRear)
	}

	swVersion := ""
	swStatus := ""
	if snap.SoftwareUpdateVersion != nil && *snap.SoftwareUpdateVersion != "" {
		swVersion = *snap.SoftwareUpdateVersion
		swStatus = "available"
	}

	carVersion := ""
	if snap.CarVersion != nil {
		carVersion = *snap.CarVersion
	}

	chargeState := map[string]any{
		"battery_heater_on":             derefBool(snap.BatteryHeaterOn),
		"battery_level":                 roundFloatPtr(snap.EffectiveBatteryLevel()),
		"battery_range":                 snap.EffectiveRange(),
		"charge_current_request":        roundFloatPtr(snap.ChargeCurrentRequest),
		"charge_current_request_max":    roundFloatPtr(snap.ChargeCurrentRequestMax),
		"charge_energy_added":           snap.ChargeEnergyAddedKWh(),
		"charge_limit_soc":              roundFloatPtr(snap.ChargeLimitSoc),
		"charge_port_door_open":         derefBool(snap.ChargePortDoorOpen),
		"charge_port_latch":             chargePortLatch,
		"charger_actual_current":        roundFloatPtr(snap.ChargeAmps),
		"charger_phases":                snap.ChargerPhases,
		"charger_power":                 snap.ChargerPowerKW(),
		"charger_voltage":               roundFloatPtr(snap.ChargerVoltage),
		"charging_state":                chargingState,
		"est_battery_range":             snap.EstRange,
		"fast_charger_brand":            nil,
		"fast_charger_present":          derefBool(snap.FastChargerPresent),
		"fast_charger_type":             fastChargerType,
		"ideal_battery_range":           snap.IdealRange,
		"scheduled_charging_start_time": nil,
		"time_to_full_charge":           snap.TimeToFullCharge,
		"timestamp":                     ts.UnixMilli(),
		"usable_battery_level":          roundFloatPtr(snap.EffectiveBatteryLevel()),
	}

	climateState := map[string]any{
		"driver_temp_setting":    snap.DriverTempSetting,
		"inside_temp":            snap.InsideTemp,
		"is_climate_on":          derefBool(snap.IsClimateOn),
		"is_preconditioning":     derefBool(snap.PreconditioningEnabled),
		"outside_temp":           snap.OutsideTemp,
		"passenger_temp_setting": snap.PassengerTempSetting,
		"timestamp":              ts.UnixMilli(),
	}

	driveState := map[string]any{
		"gps_as_of":   ts.Unix(),
		"heading":     roundFloatPtr(snap.Heading),
		"latitude":    snap.Latitude,
		"longitude":   snap.Longitude,
		"power":       powerInt,
		"shift_state": shiftState,
		"speed":       roundFloatPtr(snap.Speed),
		"timestamp":   ts.UnixMilli(),
	}

	guiSettings := map[string]any{
		"gui_distance_units":    "km/hr",
		"gui_temperature_units": "C",
	}

	vehicleConfig := map[string]any{
		"car_type":       snap.CarType,
		"exterior_color": snap.ExteriorColor,
		"timestamp":      ts.UnixMilli(),
		"trim_badging":   snap.TrimBadging,
		"wheel_type":     snap.WheelType,
	}

	vehicleState := map[string]any{
		"api_version":          80,
		"car_version":          carVersion,
		"center_display_state": 0,
		"df":                   df,
		"dr":                   dr,
		"fd_window":            boolPtrToInt(snap.FdWindowOpen),
		"fp_window":            boolPtrToInt(snap.FpWindowOpen),
		"ft":                   ft,
		"is_user_present":      false,
		"locked":               derefBool(snap.Locked),
		"odometer":             snap.Odometer,
		"pf":                   pf,
		"pr":                   pr,
		"rd_window":            boolPtrToInt(snap.RdWindowOpen),
		"rp_window":            boolPtrToInt(snap.RpWindowOpen),
		"rt":                   rt,
		"sentry_mode":          derefBool(snap.SentryMode),
		"software_update": map[string]any{
			"status":  swStatus,
			"version": swVersion,
		},
		"timestamp":        ts.UnixMilli(),
		"tpms_pressure_fl": snap.TpmsPressureFl,
		"tpms_pressure_fr": snap.TpmsPressureFr,
		"tpms_pressure_rl": snap.TpmsPressureRl,
		"tpms_pressure_rr": snap.TpmsPressureRr,
		"vehicle_name":     snap.DisplayName(),
	}

	resp := buildVehicleSummary(snap, now, grace)
	resp["charge_state"] = chargeState
	resp["climate_state"] = climateState
	resp["drive_state"] = driveState
	resp["gui_settings"] = guiSettings
	resp["vehicle_config"] = vehicleConfig
	resp["vehicle_state"] = vehicleState
	return resp
}

func roundFloatPtr(p *float64) *int {
	if p == nil {
		return nil
	}
	v := int(math.Round(*p))
	return &v
}

func derefBool(p *bool) bool {
	if p == nil {
		return false
	}
	return *p
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func boolPtrToInt(p *bool) int {
	if p != nil && *p {
		return 1
	}
	return 0
}

// --- Legacy Streaming WebSocket (/streaming/) ---

type clientMessage struct {
	MsgType string `json:"msg_type"`
	Token   string `json:"token"`
	Value   string `json:"value"`
	Tag     string `json:"tag"`
}

type helloMessage struct {
	MsgType           string `json:"msg_type"`
	ConnectionTimeout int    `json:"connection_timeout"`
}

type updateMessage struct {
	MsgType string `json:"msg_type"`
	Tag     string `json:"tag"`
	Value   string `json:"value"`
}

type errorMessage struct {
	MsgType   string `json:"msg_type"`
	Tag       string `json:"tag,omitempty"`
	ErrorType string `json:"error_type"`
	Value     string `json:"value"`
}

type activeSub struct {
	cancel  context.CancelFunc
	unsub   func()
	columns []string
}

func (s *Server) handleStreaming(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.logger.Warn("websocket upgrade failed", "remote", r.RemoteAddr, "error", err)
		return
	}

	s.logger.Info("websocket client connected", "remote", r.RemoteAddr, "path", r.URL.Path)

	connCtx, connCancel := context.WithCancel(r.Context())
	defer connCancel()

	var writeMu sync.Mutex
	writeJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteJSON(v)
	}
	writePing := func() error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(5*time.Second))
	}

	var subsMu sync.Mutex
	subs := make(map[string]*activeSub)
	cleanupAll := func() {
		subsMu.Lock()
		for tag, sub := range subs {
			sub.cancel()
			sub.unsub()
			delete(subs, tag)
		}
		subsMu.Unlock()
	}
	defer func() {
		cleanupAll()
		_ = conn.Close()
		s.logger.Info("websocket client disconnected", "remote", r.RemoteAddr)
	}()

	if err := writeJSON(helloMessage{
		MsgType:           "control:hello",
		ConnectionTimeout: s.connectionTimeout,
	}); err != nil {
		s.logger.Warn("failed to send control:hello", "remote", r.RemoteAddr, "error", err)
		return
	}

	if s.heartbeatInterval > 0 {
		go func() {
			ticker := time.NewTicker(s.heartbeatInterval)
			defer ticker.Stop()
			for {
				select {
				case <-connCtx.Done():
					return
				case <-ticker.C:
					if err := writePing(); err != nil {
						connCancel()
						return
					}
				}
			}
		}()
	}

	conn.SetPongHandler(func(string) error {
		return nil
	})

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				s.logger.Debug("websocket read closed", "remote", r.RemoteAddr, "error", err)
			}
			return
		}

		var msg clientMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			s.logger.Warn("invalid websocket json from client", "remote", r.RemoteAddr, "error", err)
			_ = writeJSON(errorMessage{
				MsgType:   "data:error",
				ErrorType: "client_error",
				Value:     "invalid json",
			})
			continue
		}

		switch msg.MsgType {
		case "data:subscribe_oauth":
			if s.authToken != "" && msg.Token != s.authToken {
				s.logger.Warn("rejected unauthorized websocket subscribe", "remote", r.RemoteAddr, "tag", msg.Tag)
				_ = writeJSON(errorMessage{
					MsgType:   "data:error",
					Tag:       msg.Tag,
					ErrorType: "client_error",
					Value:     "unauthorized",
				})
				continue
			}

			tag := strings.TrimSpace(msg.Tag)
			if tag == "" {
				_ = writeJSON(errorMessage{
					MsgType:   "data:error",
					ErrorType: "client_error",
					Value:     "missing tag (ensure TESLA_WSS_USE_VIN=true in TeslaMate)",
				})
				continue
			}

			columns := parseColumns(msg.Value)

			subsMu.Lock()
			if existing, ok := subs[tag]; ok {
				existing.cancel()
				existing.unsub()
				delete(subs, tag)
			}

			ch, unsub, initial := s.hub.Subscribe(tag)
			subCtx, subCancel := context.WithCancel(connCtx)
			subs[tag] = &activeSub{
				cancel:  subCancel,
				unsub:   unsub,
				columns: columns,
			}
			subsMu.Unlock()

			s.logger.Info("subscribed websocket client to vehicle",
				"remote", r.RemoteAddr,
				"vin", tag,
				"columns", len(columns),
			)

			if initial != nil {
				if err := writeJSON(updateMessage{
					MsgType: "data:update",
					Tag:     tag,
					Value:   initial.FormatCSV(columns),
				}); err != nil {
					return
				}
			}

			go func(vin string, cols []string, updates <-chan state.VehicleSnapshot, ctx context.Context) {
				for {
					select {
					case <-ctx.Done():
						return
					case snap := <-updates:
						if err := writeJSON(updateMessage{
							MsgType: "data:update",
							Tag:     vin,
							Value:   snap.FormatCSV(cols),
						}); err != nil {
							connCancel()
							return
						}
					}
				}
			}(tag, columns, ch, subCtx)

		case "data:unsubscribe":
			tag := strings.TrimSpace(msg.Tag)
			subsMu.Lock()
			if existing, ok := subs[tag]; ok {
				existing.cancel()
				existing.unsub()
				delete(subs, tag)
				s.logger.Info("unsubscribed websocket client from vehicle", "remote", r.RemoteAddr, "vin", tag)
			}
			subsMu.Unlock()

		default:
			s.logger.Debug("ignoring unknown websocket message type", "remote", r.RemoteAddr, "msg_type", msg.MsgType)
		}
	}
}

func parseColumns(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return state.DefaultColumns
	}
	parts := strings.Split(trimmed, ",")
	cols := make([]string, 0, len(parts))
	for _, p := range parts {
		if c := strings.TrimSpace(p); c != "" {
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return state.DefaultColumns
	}
	return cols
}

// --- Health & Diagnostics ---

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.readiness != nil && !s.readiness.Connected() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not_ready","reason":"zmq_disconnected"}`))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ready"}`))
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	type statusResponse struct {
		UptimeSeconds float64        `json:"uptime_seconds"`
		ZMQEndpoint   string         `json:"zmq_endpoint"`
		ZMQConnected  bool           `json:"zmq_connected"`
		Stats         state.HubStats `json:"stats"`
	}

	resp := statusResponse{
		UptimeSeconds: time.Since(s.startedAt).Seconds(),
		Stats:         s.hub.Stats(),
	}
	if s.readiness != nil {
		resp.ZMQEndpoint = s.readiness.Endpoint()
		resp.ZMQConnected = s.readiness.Connected()
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write(dashboardHTML)
	}
}

func (s *Server) handleDebugState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	type vehicleDebug struct {
		ID                   int64                 `json:"id"`
		VIN                  string                `json:"vin"`
		DisplayName          string                `json:"display_name"`
		State                string                `json:"state"`
		PowerKW              *float64              `json:"power_kw,omitempty"`
		ChargerPowerKW       *int                  `json:"charger_power_kw,omitempty"`
		ChargeEnergyAddedKWh float64               `json:"charge_energy_added_kwh"`
		Snapshot             state.VehicleSnapshot `json:"snapshot"`
	}

	type debugStateResponse struct {
		UptimeSeconds     float64        `json:"uptime_seconds"`
		ZMQEndpoint       string         `json:"zmq_endpoint"`
		ZMQConnected      bool           `json:"zmq_connected"`
		SleepGraceSeconds float64        `json:"sleep_grace_seconds"`
		Stats             state.HubStats `json:"stats"`
		Vehicles          []vehicleDebug `json:"vehicles"`
	}

	now := time.Now().UTC()
	grace := s.hub.SleepGracePeriod()
	snaps := s.hub.ListVehicles()

	vehicles := make([]vehicleDebug, 0, len(snaps))
	for _, snap := range snaps {
		var powerPtr *float64
		if kw, ok := snap.PowerKW(); ok {
			powerPtr = &kw
		}
		vehicles = append(vehicles, vehicleDebug{
			ID:                   snap.ID,
			VIN:                  snap.VIN,
			DisplayName:          snap.DisplayName(),
			State:                snap.EffectiveState(now, grace),
			PowerKW:              powerPtr,
			ChargerPowerKW:       snap.ChargerPowerKW(),
			ChargeEnergyAddedKWh: snap.ChargeEnergyAddedKWh(),
			Snapshot:             snap,
		})
	}

	resp := debugStateResponse{
		UptimeSeconds:     time.Since(s.startedAt).Seconds(),
		SleepGraceSeconds: grace.Seconds(),
		Stats:             s.hub.Stats(),
		Vehicles:          vehicles,
	}
	if s.readiness != nil {
		resp.ZMQEndpoint = s.readiness.Endpoint()
		resp.ZMQConnected = s.readiness.Connected()
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	now := time.Now().UTC()
	grace := s.hub.SleepGracePeriod()
	stats := s.hub.Stats()
	snaps := s.hub.ListVehicles()

	zmqConnected := 0
	if s.readiness != nil && s.readiness.Connected() {
		zmqConnected = 1
	}

	var b strings.Builder
	b.WriteString("# HELP tesla_bridge_up Whether the tesla-telemetry-bridge HTTP server is running.\n")
	b.WriteString("# TYPE tesla_bridge_up gauge\n")
	b.WriteString("tesla_bridge_up 1\n")

	b.WriteString("# HELP tesla_bridge_uptime_seconds Seconds since bridge process started.\n")
	b.WriteString("# TYPE tesla_bridge_uptime_seconds gauge\n")
	fmt.Fprintf(&b, "tesla_bridge_uptime_seconds %.3f\n", time.Since(s.startedAt).Seconds())

	b.WriteString("# HELP tesla_bridge_zmq_connected Whether the upstream ZMQ subscriber is connected (1=connected, 0=disconnected).\n")
	b.WriteString("# TYPE tesla_bridge_zmq_connected gauge\n")
	fmt.Fprintf(&b, "tesla_bridge_zmq_connected %d\n", zmqConnected)

	b.WriteString("# HELP tesla_bridge_messages_received_total Total ZMQ telemetry and connectivity messages received.\n")
	b.WriteString("# TYPE tesla_bridge_messages_received_total counter\n")
	fmt.Fprintf(&b, "tesla_bridge_messages_received_total %d\n", stats.MessagesReceived)

	b.WriteString("# HELP tesla_bridge_messages_published_total Total WebSocket data:update frames published.\n")
	b.WriteString("# TYPE tesla_bridge_messages_published_total counter\n")
	fmt.Fprintf(&b, "tesla_bridge_messages_published_total %d\n", stats.MessagesPublished)

	b.WriteString("# HELP tesla_bridge_decode_errors_total Total ZMQ payload decode errors.\n")
	b.WriteString("# TYPE tesla_bridge_decode_errors_total counter\n")
	fmt.Fprintf(&b, "tesla_bridge_decode_errors_total %d\n", stats.DecodeErrors)

	b.WriteString("# HELP tesla_bridge_ws_subscribers Active TeslaMate WebSocket vehicle subscriptions.\n")
	b.WriteString("# TYPE tesla_bridge_ws_subscribers gauge\n")
	fmt.Fprintf(&b, "tesla_bridge_ws_subscribers %d\n", stats.ActiveSubscribers)

	b.WriteString("# HELP tesla_bridge_vehicles_tracked Number of vehicles cached in the bridge.\n")
	b.WriteString("# TYPE tesla_bridge_vehicles_tracked gauge\n")
	fmt.Fprintf(&b, "tesla_bridge_vehicles_tracked %d\n", len(snaps))

	if len(snaps) > 0 {
		b.WriteString("# HELP tesla_bridge_vehicle_online Effective vehicle connectivity state (1=online, 0=asleep).\n")
		b.WriteString("# TYPE tesla_bridge_vehicle_online gauge\n")
		for _, snap := range snaps {
			online := 0
			if snap.EffectiveState(now, grace) == "online" {
				online = 1
			}
			fmt.Fprintf(&b, "tesla_bridge_vehicle_online{vin=%q} %d\n", snap.VIN, online)
		}

		b.WriteString("# HELP tesla_bridge_vehicle_last_update_timestamp_seconds Unix timestamp of last telemetry update for a vehicle.\n")
		b.WriteString("# TYPE tesla_bridge_vehicle_last_update_timestamp_seconds gauge\n")
		for _, snap := range snaps {
			if !snap.UpdatedAt.IsZero() {
				fmt.Fprintf(&b, "tesla_bridge_vehicle_last_update_timestamp_seconds{vin=%q} %d\n", snap.VIN, snap.UpdatedAt.Unix())
			}
		}

		b.WriteString("# HELP tesla_bridge_vehicle_battery_level_percent Cached battery state of charge percentage.\n")
		b.WriteString("# TYPE tesla_bridge_vehicle_battery_level_percent gauge\n")
		for _, snap := range snaps {
			if lvl := snap.EffectiveBatteryLevel(); lvl != nil {
				fmt.Fprintf(&b, "tesla_bridge_vehicle_battery_level_percent{vin=%q} %.2f\n", snap.VIN, *lvl)
			}
		}

		b.WriteString("# HELP tesla_bridge_vehicle_odometer_miles Cached vehicle odometer in miles.\n")
		b.WriteString("# TYPE tesla_bridge_vehicle_odometer_miles gauge\n")
		for _, snap := range snaps {
			if snap.Odometer != nil {
				fmt.Fprintf(&b, "tesla_bridge_vehicle_odometer_miles{vin=%q} %.2f\n", snap.VIN, *snap.Odometer)
			}
		}
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}
