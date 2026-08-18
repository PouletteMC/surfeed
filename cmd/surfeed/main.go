// Command surfeed is a durable, async, single-writer replication daemon for
// SurrealDB, using NATS JetStream as the transport. See `surfeed capture
// -h` and `surfeed apply -h`.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/PouletteMC/surfeed/internal/apply"
	"github.com/PouletteMC/surfeed/internal/capture"
	"github.com/PouletteMC/surfeed/internal/config"
	"github.com/PouletteMC/surfeed/internal/logging"
	"github.com/PouletteMC/surfeed/internal/metrics"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "capture":
		os.Exit(runCapture(os.Args[2:]))
	case "apply":
		os.Exit(runApply(os.Args[2:]))
	case "-h", "--help", "help":
		usage()
		os.Exit(0)
	default:
		fmt.Fprintf(os.Stderr, "surfeed: unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `surfeed — durable, async, single-writer SurrealDB replication

Usage:
  surfeed capture -config <path>   Run the primary-side change capture process
  surfeed apply   -config <path>   Run a replica-side apply process

Run "surfeed capture -h" or "surfeed apply -h" for subcommand flags.`)
}

func runCapture(args []string) int {
	fs := flag.NewFlagSet("capture", flag.ExitOnError)
	configPath := fs.String("config", "", "path to capture config YAML (required)")
	fs.Parse(args)

	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "surfeed capture: -config is required")
		return 2
	}
	cfg, err := config.LoadCapture(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	log := logging.New(cfg.LogLevel)
	m := metrics.NewCapture()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := m.Serve(ctx, cfg.Metrics.ListenAddr, log); err != nil {
			log.Error("metrics server error", "error", err)
		}
	}()

	if err := capture.Run(ctx, cfg, log, m); err != nil {
		log.Error("capture exited with error", "error", err)
		return 1
	}
	log.Info("capture stopped")
	return 0
}

func runApply(args []string) int {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	configPath := fs.String("config", "", "path to apply config YAML (required)")
	fs.Parse(args)

	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "surfeed apply: -config is required")
		return 2
	}
	cfg, err := config.LoadApply(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	log := logging.New(cfg.LogLevel)
	m := metrics.NewApply(cfg.ReplicaID)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := m.Serve(ctx, cfg.Metrics.ListenAddr, log); err != nil {
			log.Error("metrics server error", "error", err)
		}
	}()

	if err := apply.Run(ctx, cfg, log, m); err != nil {
		log.Error("apply exited with error", "error", err)
		return 1
	}
	log.Info("apply stopped")
	return 0
}
