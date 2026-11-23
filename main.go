// pushover-queue accepts Pushover notifications locally, stores them on disk,
// and delivers them to the Pushover API in order, retrying until the network
// comes back.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const defaultAPIURL = "https://api.pushover.net/1/messages.json"

type config struct {
	ListenAddr   string
	DataDir      string
	APIURL       string
	UpstreamURL  string // relay mode: another pushover-queue to forward to
	Token        string
	User         string
	MinBackoff   time.Duration
	MaxBackoff   time.Duration
	MaxAge       time.Duration
	SendTimeout  time.Duration
	SendInterval time.Duration
	LogLevel     slog.Level
}

func loadConfig() (config, error) {
	c := config{
		ListenAddr:  env("LISTEN_ADDR", ":8080"),
		DataDir:     env("DATA_DIR", "/data"),
		APIURL:      env("PUSHOVER_API_URL", defaultAPIURL),
		UpstreamURL: os.Getenv("UPSTREAM_URL"),
		Token:       os.Getenv("PUSHOVER_TOKEN"),
		User:        os.Getenv("PUSHOVER_USER"),
	}
	var errs []error
	dur := func(key, def string) time.Duration {
		d, err := time.ParseDuration(env(key, def))
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", key, err))
		}
		return d
	}
	c.MinBackoff = dur("RETRY_MIN", "5s")
	c.MaxBackoff = dur("RETRY_MAX", "60s")
	c.MaxAge = dur("MAX_AGE", "0s")
	c.SendTimeout = dur("SEND_TIMEOUT", "20s")
	// No pacing by default: Pushover limits concurrent connections, not
	// request rate, and asks for sequential requests over one keep-alive
	// connection, which is what the sender does (see newClient).
	c.SendInterval = dur("SEND_INTERVAL", "0s")
	if c.UpstreamURL != "" {
		if os.Getenv("PUSHOVER_API_URL") != "" {
			errs = append(errs, errors.New("set either UPSTREAM_URL or PUSHOVER_API_URL, not both"))
		}
		u, err := url.Parse(c.UpstreamURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("UPSTREAM_URL must be an http(s) URL like http://parent:8080, got %q", c.UpstreamURL))
		}
		c.APIURL = strings.TrimRight(c.UpstreamURL, "/") + "/1/messages.json"
	}
	if err := c.LogLevel.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	if c.MinBackoff <= 0 || c.MaxBackoff < c.MinBackoff {
		errs = append(errs, errors.New("need 0 < RETRY_MIN <= RETRY_MAX"))
	}
	if c.SendInterval < 0 {
		errs = append(errs, errors.New("SEND_INTERVAL must not be negative"))
	}
	// Pushover asks for at least 5s between retries. Shorter values are only
	// allowed against a non-Pushover endpoint (for testing).
	if c.APIURL == defaultAPIURL && c.MinBackoff < pushoverMinRetry {
		errs = append(errs, fmt.Errorf("RETRY_MIN must be at least %s for the Pushover API", pushoverMinRetry))
	}
	return c, errors.Join(errs...)
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck(cfg))
	}

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	q, err := OpenQueue(cfg.DataDir)
	if err != nil {
		log.Error("opening queue", "dir", cfg.DataDir, "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sender := &Sender{
		Queue:        q,
		Client:       newClient(cfg.SendTimeout),
		APIURL:       cfg.APIURL,
		Relay:        cfg.UpstreamURL != "",
		MinBackoff:   cfg.MinBackoff,
		MaxBackoff:   cfg.MaxBackoff,
		MaxAge:       cfg.MaxAge,
		SendInterval: cfg.SendInterval,
		Log:          log,
	}
	senderDone := make(chan struct{})
	go func() { sender.Run(ctx); close(senderDone) }()

	srv := &http.Server{
		Addr: cfg.ListenAddr,
		Handler: (&Server{Queue: q, DefaultTok: cfg.Token, DefaultUser: cfg.User, Relay: cfg.UpstreamURL != "",
			Log: log, Now: time.Now}).Routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()

	log.Info("started", "listen", cfg.ListenAddr, "data_dir", cfg.DataDir, "send_to", cfg.APIURL,
		"relay", cfg.UpstreamURL != "", "pending", q.Count(pendingDir), "failed", q.Count(failedDir))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("http server", "err", err)
		stop()
		<-senderDone
		os.Exit(1)
	}
	<-senderDone
	log.Info("stopped", "pending", q.Count(pendingDir))
}

// healthcheck lets the scratch image run a Docker HEALTHCHECK without curl.
func healthcheck(cfg config) int {
	host, port, err := net.SplitHostPort(cfg.ListenAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort(strings.Trim(host, "[]"), port) + "/healthz")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
