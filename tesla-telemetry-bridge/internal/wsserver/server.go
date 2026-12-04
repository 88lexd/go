package wsserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/state"
	"github.com/gorilla/websocket"
)

// ReadinessProvider reports whether upstream ZMQ connectivity is active.
type ReadinessProvider interface {
	Connected() bool
	Endpoint() string
}

// Server serves TeslaMate's legacy WebSocket streaming protocol on /streaming/
// along with /healthz, /readyz, and /status HTTP endpoints.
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
	mux.HandleFunc("/streaming/", s.handleStreaming)
	mux.HandleFunc("/streaming", s.handleStreaming)
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/status", s.handleStatus)
	return mux
}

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

	// Track active per-tag subscriptions on this WebSocket connection.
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

	// Greet the client with Tesla's control:hello frame.
	if err := writeJSON(helloMessage{
		MsgType:           "control:hello",
		ConnectionTimeout: s.connectionTimeout,
	}); err != nil {
		s.logger.Warn("failed to send control:hello", "remote", r.RemoteAddr, "error", err)
		return
	}

	// Send periodic WebSocket pings to detect broken TCP connections.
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

			// Emit cached snapshot immediately if available.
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
