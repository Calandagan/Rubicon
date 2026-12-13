package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"remote-compute-mcp/internal/mcpserver"
)

func main() {
	cfg := mcpserver.ServerConfig{
		WorkerURL: envOrDefault("WORKER_URL", "http://127.0.0.1:8765"),
		Token:     os.Getenv("WORKER_TOKEN"),
		WorkerMAC: os.Getenv("WORKER_MAC"),
		Broadcast: envOrDefault("WORKER_BROADCAST", "255.255.255.255:9"),
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := mcpserver.NewServer(cfg)
	if err := srv.ServeStdio(ctx, os.Stdin, os.Stdout); err != nil && ctx.Err() == nil {
		fmt.Fprintf(os.Stderr, "remote-compute-mcp error: %v\n", err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
