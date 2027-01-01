// Command memsieve-server exposes the memsieve Rust core over HTTP/JSON.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/zzszmyf/memsieve/internal/msffi"
	"github.com/zzszmyf/memsieve/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr, nil); err != nil {
		fmt.Fprintf(os.Stderr, "memsieve-server: %v\n", err)
		os.Exit(1)
	}
}

type config struct {
	addr             string
	schemaFile       string
	dataDir          string
	snapshot         string
	saveSnapshot     string
	saveSnapshotOnly bool
	logLevel         string
	shutdownTimeout  time.Duration
	server           server.Config
}

func envOr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return n, nil
}

func envInt64(key string, def int64) (int64, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return n, nil
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return d, nil
}

func envBool(key string, def bool) (bool, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return b, nil
}

func parseConfig(args []string, stderr io.Writer) (*config, error) {
	def := server.DefaultConfig()
	maxBody, err := envInt64("MEMSIERVE_MAX_BODY_BYTES", def.MaxBodyBytes)
	if err != nil {
		return nil, err
	}
	maxLimit, err := envInt("MEMSIERVE_MAX_LIMIT", def.MaxLimit)
	if err != nil {
		return nil, err
	}
	queryTimeout, err := envDuration("MEMSIERVE_QUERY_TIMEOUT", def.QueryTimeout)
	if err != nil {
		return nil, err
	}
	maxConc, err := envInt("MEMSIERVE_MAX_CONCURRENT_QUERIES", def.MaxConcurrentQueries)
	if err != nil {
		return nil, err
	}
	gzip, err := envBool("MEMSIERVE_GZIP", def.Gzip)
	if err != nil {
		return nil, err
	}
	accessLog, err := envBool("MEMSIERVE_ACCESS_LOG", def.AccessLog)
	if err != nil {
		return nil, err
	}
	statsCacheTTL, err := envDuration("MEMSIERVE_STATS_CACHE_TTL", def.StatsCacheTTL)
	if err != nil {
		return nil, err
	}
	shutdownTimeout, err := envDuration("MEMSIERVE_SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return nil, err
	}
	saveOnly, err := envBool("MEMSIERVE_SAVE_SNAPSHOT_ONLY", false)
	if err != nil {
		return nil, err
	}
	cfg := &config{
		addr:             envOr("MEMSIERVE_ADDR", ":8080"),
		schemaFile:       envOr("MEMSIERVE_SCHEMA_FILE", ""),
		dataDir:          envOr("MEMSIERVE_DATA_DIR", ""),
		snapshot:         envOr("MEMSIERVE_SNAPSHOT", ""),
		saveSnapshot:     envOr("MEMSIERVE_SAVE_SNAPSHOT", ""),
		saveSnapshotOnly: saveOnly,
		logLevel:         envOr("MEMSIERVE_LOG_LEVEL", "info"),
		shutdownTimeout:  shutdownTimeout,
		server: server.Config{
			MaxBodyBytes:         maxBody,
			MaxLimit:             maxLimit,
			QueryTimeout:         queryTimeout,
			MaxConcurrentQueries: maxConc,
			Gzip:                 gzip,
			AccessLog:            accessLog,
			StatsCacheTTL:        statsCacheTTL,
		},
	}
	fs := flag.NewFlagSet("memsieve-server", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.addr, "addr", cfg.addr, "listen address (env MEMSIERVE_ADDR)")
	fs.StringVar(&cfg.schemaFile, "schema-file", cfg.schemaFile, "JSON file with table schema(s) applied at startup (env MEMSIERVE_SCHEMA_FILE)")
	fs.StringVar(&cfg.dataDir, "data-dir", cfg.dataDir, "directory with <table>.ndjson files preloaded at startup (env MEMSIERVE_DATA_DIR)")
	fs.StringVar(&cfg.snapshot, "snapshot", cfg.snapshot, "load a binary MSNP snapshot at startup instead of --schema-file/--data-dir (env MEMSIERVE_SNAPSHOT)")
	fs.StringVar(&cfg.saveSnapshot, "save-snapshot", cfg.saveSnapshot, "after startup preload, write a binary MSNP snapshot to this path (env MEMSIERVE_SAVE_SNAPSHOT)")
	fs.BoolVar(&cfg.saveSnapshotOnly, "save-snapshot-only", cfg.saveSnapshotOnly, "exit after writing --save-snapshot without serving HTTP (env MEMSIERVE_SAVE_SNAPSHOT_ONLY)")
	fs.StringVar(&cfg.logLevel, "log-level", cfg.logLevel, "log level: debug|info|warn|error (env MEMSIERVE_LOG_LEVEL)")
	fs.Int64Var(&cfg.server.MaxBodyBytes, "max-body-bytes", cfg.server.MaxBodyBytes, "maximum request body size in bytes (env MEMSIERVE_MAX_BODY_BYTES)")
	fs.IntVar(&cfg.server.MaxLimit, "max-limit", cfg.server.MaxLimit, "maximum query limit (env MEMSIERVE_MAX_LIMIT)")
	fs.DurationVar(&cfg.server.QueryTimeout, "query-timeout", cfg.server.QueryTimeout, "query response timeout (env MEMSIERVE_QUERY_TIMEOUT)")
	fs.IntVar(&cfg.server.MaxConcurrentQueries, "max-concurrent-queries", cfg.server.MaxConcurrentQueries, "maximum concurrent in-flight engine calls (env MEMSIERVE_MAX_CONCURRENT_QUERIES)")
	fs.BoolVar(&cfg.server.Gzip, "gzip", cfg.server.Gzip, "enable gzip response compression (env MEMSIERVE_GZIP)")
	fs.BoolVar(&cfg.server.AccessLog, "access-log", cfg.server.AccessLog, "log every request at info level (default: debug only) (env MEMSIERVE_ACCESS_LOG)")
	fs.DurationVar(&cfg.server.StatsCacheTTL, "stats-cache-ttl", cfg.server.StatsCacheTTL, "minimum interval between engine stats refreshes for /metrics gauges (env MEMSIERVE_STATS_CACHE_TTL)")
	fs.DurationVar(&cfg.shutdownTimeout, "shutdown-timeout", cfg.shutdownTimeout, "graceful shutdown drain timeout (env MEMSIERVE_SHUTDOWN_TIMEOUT)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if cfg.snapshot != "" && (cfg.schemaFile != "" || cfg.dataDir != "") {
		return nil, fmt.Errorf("--snapshot cannot be combined with --schema-file or --data-dir")
	}
	if cfg.saveSnapshotOnly && cfg.saveSnapshot == "" {
		return nil, fmt.Errorf("--save-snapshot-only requires --save-snapshot")
	}
	return cfg, nil
}

func parseLogLevel(s string) (slog.Level, error) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(s)); err != nil {
		return 0, fmt.Errorf("invalid log level %q: %w", s, err)
	}
	return lvl, nil
}

// run starts the HTTP service and blocks until ctx is cancelled (graceful
// shutdown draining in-flight requests) or the listener fails. ready, when
// non-nil, is called with the bound address once the listener is active.
func run(ctx context.Context, args []string, stderr io.Writer, ready func(addr string)) error {
	cfg, err := parseConfig(args, stderr)
	if err != nil {
		return err
	}
	level, err := parseLogLevel(cfg.logLevel)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: level}))
	cfg.server.Logger = logger

	var eng *msffi.Engine
	if cfg.snapshot != "" {
		start := time.Now()
		eng, err = msffi.OpenSnapshot(cfg.snapshot)
		if err != nil {
			return fmt.Errorf("snapshot %s: %w", cfg.snapshot, err)
		}
		elapsed := time.Since(start)
		var rows map[string]int
		var generation uint64
		if st, serr := eng.Stats(); serr == nil {
			rows = st.TableLiveRows
			generation = st.Generation
		}
		logger.Info("loaded binary snapshot",
			"file", cfg.snapshot,
			"elapsed", elapsed.String(),
			"elapsed_ms", elapsed.Milliseconds(),
			"generation", generation,
			"rows", rows,
		)
	} else {
		eng, err = msffi.New("")
		if err != nil {
			return fmt.Errorf("create engine: %w", err)
		}
	}
	defer func() { _ = eng.Close() }()

	srv := server.New(cfg.server, eng)
	if cfg.snapshot == "" {
		if cfg.schemaFile != "" {
			names, err := server.LoadSchemaFile(srv, cfg.schemaFile)
			if err != nil {
				return fmt.Errorf("schema-file: %w", err)
			}
			logger.Info("loaded schema file", "file", cfg.schemaFile, "tables", names)
		}
		if cfg.dataDir != "" {
			start := time.Now()
			counts, err := server.PreloadDataDir(eng, cfg.dataDir)
			if err != nil {
				return fmt.Errorf("data-dir: %w", err)
			}
			elapsed := time.Since(start)
			logger.Info("preloaded NDJSON data",
				"dir", cfg.dataDir,
				"rows", counts,
				"elapsed", elapsed.String(),
				"elapsed_ms", elapsed.Milliseconds(),
			)
		}
	}
	if cfg.saveSnapshot != "" {
		start := time.Now()
		if err := eng.SaveSnapshot(cfg.saveSnapshot); err != nil {
			return fmt.Errorf("save-snapshot %s: %w", cfg.saveSnapshot, err)
		}
		elapsed := time.Since(start)
		var size int64 = -1
		if st, serr := os.Stat(cfg.saveSnapshot); serr == nil {
			size = st.Size()
		}
		logger.Info("saved binary snapshot",
			"file", cfg.saveSnapshot,
			"bytes", size,
			"elapsed", elapsed.String(),
			"elapsed_ms", elapsed.Milliseconds(),
		)
	}
	if cfg.saveSnapshotOnly {
		logger.Info("save-snapshot-only complete, exiting before serving")
		return nil
	}

	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.addr, err)
	}
	httpSrv := &http.Server{
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	logger.Info("memsieve-server listening",
		"addr", ln.Addr().String(),
		"version", msffi.Version(),
		"max_body_bytes", cfg.server.MaxBodyBytes,
		"max_limit", cfg.server.MaxLimit,
		"query_timeout", cfg.server.QueryTimeout.String(),
		"max_concurrent_queries", cfg.server.MaxConcurrentQueries,
	)
	if ready != nil {
		ready(ln.Addr().String())
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpSrv.Serve(ln) }()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining in-flight requests")
		shutCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
		defer cancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			logger.Error("graceful shutdown failed", "error", err)
			_ = httpSrv.Close()
			return fmt.Errorf("shutdown: %w", err)
		}
		logger.Info("shutdown complete")
		return nil
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	}
}
