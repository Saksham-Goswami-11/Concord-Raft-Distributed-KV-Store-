// Concord — Distributed Key-Value Store with Raft Consensus
//
// This is the main entrypoint for the Concord server.
//
// Usage:
//
//	concord --id node1 --port 50051 --data-dir ./data/node1
//	concord --id node1 --port 50051 --data-dir ./data/node1 --peers node2=localhost:50052,node3=localhost:50053
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/sakshamgoswami/concord/internal/server"
)

func main() {
	// Parse flags
	nodeID := flag.String("id", "node1", "Unique node identifier")
	port := flag.Int("port", 50051, "gRPC listen port")
	dataDir := flag.String("data-dir", "./data", "Directory for persistent data (WAL + store)")
	peersStr := flag.String("peers", "", "Comma-separated peer list: id1=host:port,id2=host:port")
	logLevel := flag.String("log-level", "info", "Log level: debug, info, warn, error")
	flag.Parse()

	// Setup logger
	logger, err := newLogger(*logLevel)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create logger: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()

	// Parse peers
	peers := parsePeers(*peersStr)

	// Create and start server
	cfg := server.Config{
		NodeID:  *nodeID,
		Address: fmt.Sprintf(":%d", *port),
		DataDir: *dataDir,
		Peers:   peers,
	}

	srv, err := server.New(cfg, logger)
	if err != nil {
		logger.Fatal("failed to create server", zap.Error(err))
	}

	if err := srv.Start(); err != nil {
		logger.Fatal("failed to start server", zap.Error(err))
	}

	logger.Info("Concord server started",
		zap.String("nodeID", *nodeID),
		zap.Int("port", *port),
		zap.String("dataDir", *dataDir),
		zap.Int("peers", len(peers)),
	)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh

	logger.Info("received shutdown signal", zap.String("signal", sig.String()))

	if err := srv.Stop(); err != nil {
		logger.Error("error during shutdown", zap.Error(err))
		os.Exit(1)
	}

	logger.Info("Concord server stopped cleanly")
}

func parsePeers(s string) map[string]string {
	peers := make(map[string]string)
	if s == "" {
		return peers
	}

	for _, pair := range strings.Split(s, ",") {
		parts := strings.SplitN(strings.TrimSpace(pair), "=", 2)
		if len(parts) == 2 {
			peers[parts[0]] = parts[1]
		}
	}
	return peers
}

func newLogger(level string) (*zap.Logger, error) {
	var lvl zapcore.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = zap.DebugLevel
	case "info":
		lvl = zap.InfoLevel
	case "warn":
		lvl = zap.WarnLevel
	case "error":
		lvl = zap.ErrorLevel
	default:
		lvl = zap.InfoLevel
	}

	cfg := zap.Config{
		Level:       zap.NewAtomicLevelAt(lvl),
		Development: true,
		Encoding:    "console",
		EncoderConfig: zapcore.EncoderConfig{
			TimeKey:        "T",
			LevelKey:       "L",
			NameKey:        "N",
			CallerKey:      "C",
			MessageKey:     "M",
			StacktraceKey:  "S",
			LineEnding:     zapcore.DefaultLineEnding,
			EncodeLevel:    zapcore.CapitalColorLevelEncoder,
			EncodeTime:     zapcore.ISO8601TimeEncoder,
			EncodeDuration: zapcore.StringDurationEncoder,
			EncodeCaller:   zapcore.ShortCallerEncoder,
		},
		OutputPaths:      []string{"stderr"},
		ErrorOutputPaths: []string{"stderr"},
	}

	return cfg.Build()
}
