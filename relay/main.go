// Command relay publishes the outbox rows of every service database to Kafka (ADR 0010).
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

type config struct {
	brokers  []string
	username string
	password string
	sources  []*source
}

func main() {
	addr := cmp.Or(os.Getenv("HTTP_ADDR"), ":8080")
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := healthcheck(addr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(addr); err != nil {
		slog.Error("relay stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(addr string) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		slog.Warn("OTLP export is not implemented, let the collector scrape /metrics")
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	mux := http.NewServeMux()
	// Only "the process answers". A broken source must not get the relay restarted, that would stop the others too.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) { writeMetrics(w, cfg.sources) })
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server", "error", err.Error())
		}
	})
	for _, s := range cfg.sources {
		wg.Go(func() { s.run(stop, cfg) })
	}
	slog.Info("relay started", "sources", len(cfg.sources))
	<-stop.Done()
	slog.Info("relay stopping")
	server.Close()
	wg.Wait()
	return nil
}

func loadConfig() (*config, error) {
	cfg := &config{brokers: strings.Split(os.Getenv("KAFKA_BROKERS"), ","), username: os.Getenv("KAFKA_USERNAME")}
	if cfg.brokers[0] == "" || cfg.username == "" {
		return nil, errors.New("KAFKA_BROKERS and KAFKA_USERNAME are required")
	}
	password, err := os.ReadFile(os.Getenv("KAFKA_PASSWORD_FILE"))
	if err != nil {
		return nil, fmt.Errorf("KAFKA_PASSWORD_FILE: %w", err)
	}
	cfg.password = strings.TrimSpace(string(password))
	list, err := os.ReadFile(os.Getenv("RELAY_SOURCES_FILE"))
	if err != nil {
		return nil, fmt.Errorf("RELAY_SOURCES_FILE: %w", err)
	}
	if err := json.Unmarshal(list, &cfg.sources); err != nil {
		return nil, fmt.Errorf("RELAY_SOURCES_FILE: %w", err)
	}
	seen := map[string]bool{}
	for _, s := range cfg.sources {
		if s.Name == "" || s.DSNFile == "" || seen[s.Name] {
			return nil, fmt.Errorf("source %q: name and dsn_file are required and names are unique", s.Name)
		}
		// The topic is implied by the name. Checking it turns a copy-paste mistake into a refusal to start.
		if s.Topic != s.Name+".events" {
			return nil, fmt.Errorf("source %q: topic must be %q, not %q", s.Name, s.Name+".events", s.Topic)
		}
		seen[s.Name] = true
	}
	if len(cfg.sources) == 0 {
		return nil, errors.New("RELAY_SOURCES_FILE has no source")
	}
	return cfg, nil
}

func healthcheck(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort(cmp.Or(host, "127.0.0.1"), port) + "/healthz")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return nil
}
