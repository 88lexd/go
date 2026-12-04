package zmqsub

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/decoder"
	"github.com/88lexd/tesla-telemetry-bridge/internal/state"
	"github.com/go-zeromq/zmq4"
)

// Subscriber maintains a persistent ZeroMQ SUB connection to fleet-telemetry
// and feeds decoded vehicle telemetry & connectivity updates into the state Hub.
type Subscriber struct {
	endpoint     string
	topic        string
	reconnectMin time.Duration
	reconnectMax time.Duration
	hub          *state.Hub
	logger       *slog.Logger

	connected atomic.Bool
}

// New creates a new ZMQ subscriber.
func New(endpoint, topic string, reconnectMin, reconnectMax time.Duration, hub *state.Hub, logger *slog.Logger) *Subscriber {
	return &Subscriber{
		endpoint:     endpoint,
		topic:        topic,
		reconnectMin: reconnectMin,
		reconnectMax: reconnectMax,
		hub:          hub,
		logger:       logger,
	}
}

// Connected reports whether the ZMQ socket is currently dialed and receiving.
func (s *Subscriber) Connected() bool {
	return s.connected.Load()
}

// Endpoint returns the configured ZMQ endpoint URI.
func (s *Subscriber) Endpoint() string {
	return s.endpoint
}

// Run blocks until ctx is cancelled, automatically reconnecting with exponential backoff
// whenever the upstream ZMQ endpoint (or Tailscale sidecar) is unavailable.
func (s *Subscriber) Run(ctx context.Context) {
	backoff := s.reconnectMin

	for {
		if ctx.Err() != nil {
			return
		}

		err := s.runOnce(ctx)
		s.connected.Store(false)

		if ctx.Err() != nil {
			return
		}

		if err != nil {
			s.logger.Warn("zmq subscriber disconnected, retrying",
				"endpoint", s.endpoint,
				"error", err,
				"retry_in", backoff.String(),
			)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		backoff *= 2
		if backoff > s.reconnectMax {
			backoff = s.reconnectMax
		}
	}
}

func (s *Subscriber) runOnce(ctx context.Context) error {
	sub := zmq4.NewSub(ctx)
	defer func() {
		_ = sub.Close()
	}()

	s.logger.Info("connecting to zmq endpoint", "endpoint", s.endpoint, "topic", s.topic)
	if err := sub.Dial(s.endpoint); err != nil {
		return err
	}
	if err := sub.SetOption(zmq4.OptionSubscribe, s.topic); err != nil {
		return err
	}

	s.connected.Store(true)
	s.logger.Info("connected to zmq endpoint", "endpoint", s.endpoint, "topic", s.topic)

	for {
		msg, err := sub.Recv()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return err
		}

		s.handleMessage(msg)
	}
}

func (s *Subscriber) handleMessage(msg zmq4.Msg) {
	var topic string
	var payloadBytes []byte

	switch len(msg.Frames) {
	case 0:
		return
	case 1:
		payloadBytes = msg.Frames[0]
	default:
		topic = string(msg.Frames[0])
		payloadBytes = msg.Frames[1]
	}

	if decoder.IsConnectivityTopic(topic) {
		connUpdate, err := decoder.DecodeConnectivity(payloadBytes)
		if err != nil {
			s.hub.RecordDecodeError()
			s.logger.Warn("failed to decode connectivity payload", "topic", topic, "error", err)
			return
		}
		s.logger.Info("received vehicle connectivity event",
			"topic", topic,
			"vin", connUpdate.VIN,
			"connected", connUpdate.Connected,
		)
		s.hub.ApplyConnectivity(connUpdate)
		return
	}

	if !decoder.IsVehicleTopic(topic) {
		s.logger.Debug("ignoring non-vehicle zmq topic", "topic", topic)
		return
	}

	payload, err := decoder.DecodePayload(payloadBytes)
	if err != nil {
		s.hub.RecordDecodeError()
		s.logger.Warn("failed to decode zmq payload", "topic", topic, "bytes", len(payloadBytes), "error", err)
		return
	}

	update, err := decoder.ExtractUpdate(payload)
	if err != nil {
		s.hub.RecordDecodeError()
		s.logger.Warn("failed to extract telemetry update", "topic", topic, "error", err)
		return
	}

	s.logger.Debug("received telemetry update",
		"topic", topic,
		"vin", update.VIN,
		"timestamp", update.Timestamp,
		"data_points", len(payload.GetData()),
	)
	s.hub.Apply(update)
}
