package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/88lexd/tesla-telemetry-bridge/internal/config"
	"github.com/88lexd/tesla-telemetry-bridge/internal/state"
	"github.com/88lexd/tesla-telemetry-bridge/internal/wsserver"
	"github.com/88lexd/tesla-telemetry-bridge/internal/zmqsub"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	hub := state.NewHubWithOptions(state.Options{
		MinEmitInterval:   cfg.MinEmitInterval,
		InvertPackCurrent: cfg.InvertPackCurrent,
		StateFile:         cfg.StateFile,
		SleepGracePeriod:  cfg.SleepGracePeriod,
		SeedVINs:          cfg.SeedVINs,
		Logger:            logger,
	})

	sub := zmqsub.New(
		cfg.ZMQEndpoint,
		cfg.ZMQTopic,
		cfg.ZMQReconnectMin,
		cfg.ZMQReconnectMax,
		hub,
		logger,
	)

	go sub.Run(ctx)

	ws := wsserver.New(
		hub,
		sub,
		cfg.AuthToken,
		cfg.WSConnectionTimeout,
		cfg.WSHeartbeatInterval,
		logger,
	)

	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           ws.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("starting tesla-telemetry-bridge",
			"listen_addr", cfg.ListenAddr,
			"zmq_endpoint", cfg.ZMQEndpoint,
			"zmq_topic", cfg.ZMQTopic,
			"state_file", cfg.StateFile,
			"sleep_grace", cfg.SleepGracePeriod.String(),
			"auth_enabled", cfg.AuthToken != "",
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down tesla-telemetry-bridge")

	if err := hub.Close(); err != nil {
		logger.Warn("failed to flush state file on shutdown", "error", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}
}
