package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jmjlabs/net-rate-limiter/internal/demo"
	"github.com/jmjlabs/net-rate-limiter/internal/limiter"
	"github.com/jmjlabs/net-rate-limiter/internal/middleware"
)

func main() {
	runDemo := flag.Bool("demo", false, "run self-contained multi-algorithm rate-limiting walkthrough and exit")
	listenAddr := flag.String("listen", ":8085", "HTTP gateway listen address")
	upstreamRaw := flag.String("upstream", "", "optional upstream HTTP origin URL to reverse-proxy behind rate limiter")
	algo := flag.String("algorithm", "token-bucket", "algorithm: token-bucket, fixed-window, sliding-log, sliding-counter")
	limit := flag.Int("limit", 20, "permitted requests per window")
	burst := flag.Int("burst", 20, "token-bucket burst capacity")
	window := flag.Duration("window", time.Second, "quota window duration")
	shards := flag.Int("shards", 32, "number of lock-striped hash shards")
	trustXFF := flag.Bool("trust-xff", false, "extract client IP from X-Forwarded-For header")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "graceful drain timeout")
	flag.Parse()

	if *runDemo {
		if err := demo.RunCLI(os.Stdout); err != nil {
			os.Exit(1)
		}
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	engine, err := limiter.New(limiter.Config{
		Algorithm: limiter.Algorithm(*algo),
		Limit:     *limit,
		Burst:     *burst,
		Window:    *window,
		Shards:    *shards,
	})
	if err != nil {
		logger.Error("invalid rate limiter configuration", "error", err)
		os.Exit(1)
	}

	stopJanitor := make(chan struct{})
	defer close(stopJanitor)
	go middleware.StartJanitor(engine, 30*time.Second, 3*(*window), stopJanitor)

	var targetHandler http.Handler
	if *upstreamRaw != "" {
		u, parseErr := url.Parse(*upstreamRaw)
		if parseErr != nil || u.Host == "" {
			logger.Error("invalid upstream URL", "error", parseErr)
			os.Exit(1)
		}
		targetHandler = httputil.NewSingleHostReverseProxy(u)
	} else {
		targetHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":    "allowed",
				"algorithm": *algo,
				"path":      r.URL.Path,
			})
		})
	}

	guard := middleware.NewGuard(engine, *trustXFF, nil)
	mux := http.NewServeMux()
	mux.Handle("/__rl/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(engine.Snapshot())
	}))
	mux.Handle("/", guard.Wrap(targetHandler))

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("rate-limiting HTTP gateway started", "addr", *listenAddr, "algorithm", *algo, "limit", *limit)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("gateway server failed", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
