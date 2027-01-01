// Package server implements the memsieve HTTP/JSON service in front of the
// Rust engine: routing, validation, limits, panic recovery, Prometheus
// metrics and graceful shutdown support.
package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/zzszmyf/memsieve/internal/msffi"
)

// Engine is the subset of msffi.Engine used by the HTTP server.
type Engine interface {
	CreateTable(schemaJSON string) error
	LoadNDJSON(table, path string) error
	ApplyBatchJSON(table string, batchJSON []byte) error
	QueryRawJSON(reqJSON []byte) ([]byte, error)
	Generation() (uint64, error)
	Stats() (*msffi.TableStats, error)
}

// Config holds server limits and tuning. Use DefaultConfig and override
// fields; zero numeric values are replaced by their defaults.
type Config struct {
	// MaxBodyBytes caps request bodies (default 4 MiB).
	MaxBodyBytes int64
	// MaxLimit caps the query limit field (default 1000).
	MaxLimit int
	// QueryTimeout bounds how long a request waits for a query (default 5s).
	QueryTimeout time.Duration
	// MaxConcurrentQueries caps in-flight engine calls (default 64).
	MaxConcurrentQueries int
	// Gzip enables gzip response compression when Accept-Encoding allows it.
	Gzip bool
	// AccessLog logs every request at info level. When false (default),
	// per-request access logs are emitted at debug level only, so they are
	// off at the default info log level.
	AccessLog bool
	// StatsCacheTTL bounds how often /metrics recomputes engine stats gauges
	// (default 5s). Batch/query paths never call Stats.
	StatsCacheTTL time.Duration
	// Logger receives structured request/error logs; nil discards logs.
	Logger *slog.Logger
	// BeforeQuery is an optional test hook invoked in the query worker
	// goroutine just before the (non-cancellable) cgo call.
	BeforeQuery func(ctx context.Context)
}

// DefaultConfig returns the production defaults.
func DefaultConfig() Config {
	return Config{
		MaxBodyBytes:         4 << 20,
		MaxLimit:             1000,
		QueryTimeout:         5 * time.Second,
		MaxConcurrentQueries: 64,
		Gzip:                 true,
		StatsCacheTTL:        5 * time.Second,
	}
}

func (c *Config) normalize() {
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = 4 << 20
	}
	if c.MaxLimit <= 0 {
		c.MaxLimit = 1000
	}
	if c.QueryTimeout <= 0 {
		c.QueryTimeout = 5 * time.Second
	}
	if c.MaxConcurrentQueries <= 0 {
		c.MaxConcurrentQueries = 64
	}
	if c.StatsCacheTTL <= 0 {
		c.StatsCacheTTL = 5 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// APIError is a structured HTTP error rendered as the JSON error envelope.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string { return e.Code + ": " + e.Message }

func apiErr(status int, code, msg string) *APIError {
	return &APIError{Status: status, Code: code, Message: msg}
}

type errorEnvelope struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// engineStatsCollector exports engine generation and live-snapshot gauges.
// Generation is updated cheaply from mutating paths (via O(1) FFI calls),
// while the full Stats() snapshot (which may be O(N) at large row counts) is
// refreshed at most once per ttl during /metrics scrapes and cached in
// between. This keeps Stats() off the batch/query hot paths.
type engineStatsCollector struct {
	engine Engine
	ttl    time.Duration
	now    func() time.Time

	genDesc  *prometheus.Desc
	liveDesc *prometheus.Desc

	mu            sync.Mutex
	last          time.Time
	generation    uint64
	liveSnapshots int
}

func newEngineStatsCollector(eng Engine, ttl time.Duration) *engineStatsCollector {
	return &engineStatsCollector{
		engine: eng,
		ttl:    ttl,
		now:    time.Now,
		genDesc: prometheus.NewDesc(
			"memsieve_engine_generation",
			"Current engine catalog generation.",
			nil, nil,
		),
		liveDesc: prometheus.NewDesc(
			"memsieve_engine_live_snapshots",
			"Published catalogs currently alive (current + pinned readers).",
			nil, nil,
		),
	}
}

func (c *engineStatsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.genDesc
	ch <- c.liveDesc
}

func (c *engineStatsCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	now := c.now()
	needFetch := c.last.IsZero() || now.Sub(c.last) >= c.ttl
	if needFetch {
		// Claim the refresh slot before releasing the lock so the (possibly
		// expensive) Stats() call never blocks setGeneration or concurrent
		// scrapes, and concurrent scrapes do not stampede Stats().
		c.last = now
	}
	c.mu.Unlock()
	if needFetch {
		if st, err := c.engine.Stats(); err == nil && st != nil {
			c.mu.Lock()
			c.liveSnapshots = st.LiveSnapshots
			if st.Generation > c.generation {
				c.generation = st.Generation
			}
			c.mu.Unlock()
		}
	}
	c.mu.Lock()
	gen, live := c.generation, c.liveSnapshots
	c.mu.Unlock()
	ch <- prometheus.MustNewConstMetric(c.genDesc, prometheus.GaugeValue, float64(gen))
	ch <- prometheus.MustNewConstMetric(c.liveDesc, prometheus.GaugeValue, float64(live))
}

// setGeneration records a generation obtained from a cheap O(1) engine call.
func (c *engineStatsCollector) setGeneration(gen uint64) {
	c.mu.Lock()
	if gen > c.generation {
		c.generation = gen
	}
	c.mu.Unlock()
}

// updateFromStats seeds the cache from an explicit full Stats() snapshot.
func (c *engineStatsCollector) updateFromStats(st *msffi.TableStats) {
	if st == nil {
		return
	}
	c.mu.Lock()
	if st.Generation > c.generation {
		c.generation = st.Generation
	}
	c.liveSnapshots = st.LiveSnapshots
	c.last = c.now()
	c.mu.Unlock()
}

// metrics bundles the Prometheus collectors owned by one Server.
type metrics struct {
	registry    *prometheus.Registry
	requests    *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	queryRows   prometheus.Histogram
	batchRows   prometheus.Counter
	engineStats *engineStatsCollector
}

func newMetrics(eng Engine, ttl time.Duration) *metrics {
	reg := prometheus.NewRegistry()
	m := &metrics{
		registry: reg,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "memsieve_http_requests_total",
			Help: "Total HTTP requests by route template and status code.",
		}, []string{"route", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "memsieve_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds by route template.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
		queryRows: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "memsieve_query_rows_returned",
			Help:    "Number of rows/ids returned by successful queries.",
			Buckets: []float64{0, 1, 5, 10, 50, 100, 250, 500, 1000, 5000, 10000},
		}),
		batchRows: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "memsieve_batch_rows_applied_total",
			Help: "Total batch operations successfully applied.",
		}),
		engineStats: newEngineStatsCollector(eng, ttl),
	}
	reg.MustRegister(m.requests, m.duration, m.queryRows, m.batchRows, m.engineStats)
	return m
}

type clusterIndexMeta struct {
	HashColumns    []string `json:"hash_columns"`
	ClusterColumns []string `json:"cluster_columns"`
	Reversed       bool     `json:"reversed"`
}

type indexesMeta struct {
	Primary []string           `json:"primary"`
	Cluster []clusterIndexMeta `json:"cluster"`
	Bitmap  []string           `json:"bitmap"`
}

// Server serves the memsieve HTTP API.
type Server struct {
	cfg     Config
	engine  Engine
	log     *slog.Logger
	metrics *metrics
	sem     chan struct{}
	mux     *http.ServeMux
	handler http.Handler

	schemasMu sync.RWMutex
	schemas   map[string]*indexesMeta
}

// New creates a Server around eng.
func New(cfg Config, eng Engine) *Server {
	cfg.normalize()
	s := &Server{
		cfg:     cfg,
		engine:  eng,
		log:     cfg.Logger,
		metrics: newMetrics(eng, cfg.StatsCacheTTL),
		sem:     make(chan struct{}, cfg.MaxConcurrentQueries),
		mux:     http.NewServeMux(),
		schemas: make(map[string]*indexesMeta),
	}
	s.routes()
	s.handler = s.buildHandler()
	return s
}

// Handler returns the full HTTP handler including middleware.
func (s *Server) Handler() http.Handler { return s.handler }

// MetricsHandler returns the Prometheus registry handler (for tests).
func (s *Server) MetricsHandler() http.Handler { return s.metricsHandler() }

func (s *Server) routes() {
	s.mux.HandleFunc("POST /v1/query", s.handleQuery)
	s.mux.HandleFunc("POST /v1/tables/{table}/rows", s.handleBatch)
	s.mux.HandleFunc("POST /v1/tables", s.handleCreateTable)
	s.mux.HandleFunc("GET /v1/tables/{table}/stats", s.handleTableStats)
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	s.mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	s.mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	s.mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	s.mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
}

func (s *Server) buildHandler() http.Handler {
	var h http.Handler = s.mux
	h = fallbackMiddleware(h)
	h = s.recoverMiddleware(h)
	if s.cfg.Gzip {
		h = gzipMiddleware(h)
	}
	h = s.observeMiddleware(h)
	h = requestIDMiddleware(h)
	return h
}

// ---------- middleware ----------

type ctxKey int

const requestIDKey ctxKey = iota

func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if !validRequestID(id) {
			id = randomRequestID()
		}
		w.Header().Set("X-Request-ID", id)
		ctx := context.WithValue(r.Context(), requestIDKey, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func requestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

func validRequestID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, c := range id {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

type requestIDGen struct {
	mu  sync.Mutex
	buf [512]byte
	off int
}

var requestIDs requestIDGen

// fill copies 16 random bytes into dst, refilling a shared random buffer in
// bulk from crypto/rand so the hot path avoids a syscall per request.
func (g *requestIDGen) fill(dst []byte) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.off+len(dst) > len(g.buf) {
		if _, err := rand.Read(g.buf[:]); err != nil {
			g.off = 0
			return false
		}
		g.off = 0
	}
	copy(dst, g.buf[g.off:g.off+len(dst)])
	g.off += len(dst)
	return true
}

func randomRequestID() string {
	var b [16]byte
	if !requestIDs.fill(b[:]) {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	var out [32]byte
	hex.Encode(out[:], b[:])
	return string(out[:])
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
	wrote  bool
}

func (w *statusWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.wrote = true
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// routeLabel maps a request path to the stable route template used as a
// metric/log label without allocating.
func routeLabel(r *http.Request) string {
	p := r.URL.Path
	switch p {
	case "/v1/query":
		return "/v1/query"
	case "/v1/tables":
		return "/v1/tables"
	case "/healthz":
		return "/healthz"
	case "/metrics":
		return "/metrics"
	case "/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/profile",
		"/debug/pprof/symbol", "/debug/pprof/trace":
		return "/debug/pprof/"
	}
	const prefix = "/v1/tables/"
	if strings.HasPrefix(p, prefix) {
		rest := p[len(prefix):]
		if i := strings.IndexByte(rest, '/'); i > 0 {
			tail := rest[i+1:]
			if strings.IndexByte(tail, '/') < 0 {
				switch tail {
				case "rows":
					return "/v1/tables/{table}/rows"
				case "stats":
					return "/v1/tables/{table}/stats"
				}
			}
		}
	}
	return "other"
}

var statusLabels = func() [600]string {
	var labels [600]string
	for i := range labels {
		labels[i] = strconv.Itoa(i)
	}
	return labels
}()

func statusLabel(code int) string {
	if code >= 0 && code < len(statusLabels) {
		return statusLabels[code]
	}
	return strconv.Itoa(code)
}

// observeMiddleware wraps one response writer to record metrics and (when
// enabled) an access log entry, avoiding duplicate wrappers and route
// computations per request.
func (s *Server) observeMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		route := routeLabel(r)
		s.metrics.requests.WithLabelValues(route, statusLabel(sw.status)).Inc()
		s.metrics.duration.WithLabelValues(route).Observe(time.Since(start).Seconds())

		level := slog.LevelInfo
		if route == "/healthz" || route == "/metrics" || route == "/debug/pprof/" {
			level = slog.LevelDebug
		}
		if !s.cfg.AccessLog && level == slog.LevelInfo {
			level = slog.LevelDebug
		}
		ctx := r.Context()
		if !s.log.Enabled(ctx, level) {
			return
		}
		s.log.Log(ctx, level, "http request",
			"request_id", requestIDFromContext(ctx),
			"method", r.Method,
			"path", r.URL.Path,
			"route", route,
			"status", sw.status,
			"bytes", sw.bytes,
			"duration_ms", float64(time.Since(start).Microseconds())/1000.0,
		)
	})
}

func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic recovered",
					"request_id", requestIDFromContext(r.Context()),
					"method", r.Method,
					"path", r.URL.Path,
					"panic", fmt.Sprint(rec),
					"stack", string(debug.Stack()),
				)
				writeError(w, r, apiErr(http.StatusInternalServerError, "internal_error", "internal server error"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// gzipResponseWriter compresses response bodies written through it.
type gzipResponseWriter struct {
	http.ResponseWriter
	gw *gzip.Writer
}

func (g *gzipResponseWriter) Write(p []byte) (int, error) { return g.gw.Write(p) }

func (g *gzipResponseWriter) Unwrap() http.ResponseWriter { return g.ResponseWriter }

func (g *gzipResponseWriter) Flush() {
	_ = g.gw.Flush()
	if f, ok := g.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func acceptsGzip(header string) bool {
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, params, _ := strings.Cut(part, ";")
		if strings.TrimSpace(name) != "gzip" {
			continue
		}
		if strings.Contains(strings.ReplaceAll(params, " ", ""), "q=0") {
			return false
		}
		return true
	}
	return false
}

func gzipMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ae := r.Header.Get("Accept-Encoding")
		if ae == "" || !acceptsGzip(ae) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Vary", "Accept-Encoding")
		w.Header().Set("Content-Encoding", "gzip")
		gw := gzip.NewWriter(w)
		defer func() { _ = gw.Close() }()
		next.ServeHTTP(&gzipResponseWriter{ResponseWriter: w, gw: gw}, r)
	})
}

// fallbackWriter converts the ServeMux's plain-text 404/405 responses into
// the JSON error envelope.
type fallbackWriter struct {
	http.ResponseWriter
	status    int
	intercept bool
}

func (f *fallbackWriter) WriteHeader(code int) {
	if (code == http.StatusNotFound || code == http.StatusMethodNotAllowed) &&
		!strings.HasPrefix(f.Header().Get("Content-Type"), "application/json") {
		f.status = code
		f.intercept = true
		return
	}
	f.ResponseWriter.WriteHeader(code)
}

func (f *fallbackWriter) Write(p []byte) (int, error) {
	if f.intercept {
		return len(p), nil
	}
	return f.ResponseWriter.Write(p)
}

func (f *fallbackWriter) Unwrap() http.ResponseWriter { return f.ResponseWriter }

func fallbackMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fw := &fallbackWriter{ResponseWriter: w}
		next.ServeHTTP(fw, r)
		if fw.intercept {
			w.Header().Del("Content-Length")
			w.Header().Del("X-Content-Type-Options")
			if fw.status == http.StatusMethodNotAllowed {
				writeError(w, r, apiErr(http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed"))
			} else {
				writeError(w, r, apiErr(http.StatusNotFound, "not_found", "not found"))
			}
		}
	})
}

// ---------- response helpers ----------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, _ *http.Request, e *APIError) {
	writeJSON(w, e.Status, errorEnvelope{Error: errorDetail{Code: e.Code, Message: e.Message}})
}

func mapEngineError(err error, fallbackStatus int) *APIError {
	var ee *msffi.EngineError
	if !errors.As(err, &ee) {
		return apiErr(fallbackStatus, "internal_error", err.Error())
	}
	switch ee.Code {
	case msffi.CodeInvalidArg:
		return apiErr(http.StatusBadRequest, "invalid_request", ee.Message)
	case msffi.CodeSchema:
		return apiErr(http.StatusBadRequest, "schema_error", ee.Message)
	case msffi.CodeQuery:
		return apiErr(http.StatusBadRequest, "query_error", ee.Message)
	case msffi.CodeTableExists:
		return apiErr(http.StatusConflict, "table_exists", ee.Message)
	case msffi.CodeTableNotFound:
		return apiErr(http.StatusNotFound, "table_not_found", ee.Message)
	case msffi.CodeBatch:
		return apiErr(http.StatusBadRequest, "batch_error", ee.Message)
	case msffi.CodeLoad:
		return apiErr(http.StatusUnprocessableEntity, "load_error", ee.Message)
	case msffi.CodeIO:
		return apiErr(http.StatusBadGateway, "io_error", ee.Message)
	case msffi.CodeUTF8:
		return apiErr(http.StatusBadRequest, "invalid_utf8", ee.Message)
	case msffi.CodePanic:
		return apiErr(http.StatusInternalServerError, "internal_error", ee.Message)
	default:
		return apiErr(http.StatusInternalServerError, "internal_error", ee.Error())
	}
}

func readBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, *APIError) {
	if r.Body == nil {
		return nil, apiErr(http.StatusBadRequest, "invalid_json", "request body is required")
	}
	if r.ContentLength > maxBytes {
		return nil, apiErr(http.StatusRequestEntityTooLarge, "body_too_large",
			fmt.Sprintf("request body exceeds %d bytes", maxBytes))
	}
	// The common case sends a known Content-Length: read exactly one
	// right-sized buffer instead of growing a 512-byte buffer per request.
	if r.ContentLength >= 0 {
		if r.ContentLength == 0 {
			return nil, nil
		}
		data := make([]byte, int(r.ContentLength))
		if _, err := io.ReadFull(r.Body, data); err != nil {
			return nil, apiErr(http.StatusBadRequest, "invalid_json", err.Error())
		}
		return data, nil
	}
	body := http.MaxBytesReader(w, r.Body, maxBytes)
	data, err := io.ReadAll(body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, apiErr(http.StatusRequestEntityTooLarge, "body_too_large",
				fmt.Sprintf("request body exceeds %d bytes", maxBytes))
		}
		return nil, apiErr(http.StatusBadRequest, "invalid_json", err.Error())
	}
	return data, nil
}

// decodeStrict decodes a single JSON value with unknown fields rejected,
// preserving the error envelope semantics of the original streaming decoder.
func decodeStrict(data []byte, dst any) *APIError {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return apiErr(http.StatusBadRequest, "invalid_json", "request body is empty")
		}
		return apiErr(http.StatusBadRequest, "invalid_json", err.Error())
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return apiErr(http.StatusBadRequest, "invalid_json", "request body must contain a single JSON value")
	}
	return nil
}

func writeRawJSON(w http.ResponseWriter, status int, raw []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// countRawIDs counts elements of the top-level "ids" array in a raw FFI
// response JSON document. It avoids decoding the full response on the hot
// path while keeping memsieve_query_rows_returned accurate.
func countRawIDs(raw []byte) int {
	needle := []byte(`"ids"`)
	off := 0
	for off < len(raw) {
		i := bytes.Index(raw[off:], needle)
		if i < 0 {
			return 0
		}
		pos := off + i + len(needle)
		pos = skipJSONSpace(raw, pos)
		if pos >= len(raw) || raw[pos] != ':' {
			off += i + len(needle)
			continue
		}
		pos = skipJSONSpace(raw, pos+1)
		if pos >= len(raw) || raw[pos] != '[' {
			off += i + len(needle)
			continue
		}
		pos++
		n := 0
		for pos < len(raw) {
			c := raw[pos]
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				pos++
				continue
			}
			if c == ']' {
				return n
			}
			n++
			for pos < len(raw) && raw[pos] != ',' && raw[pos] != ']' {
				pos++
			}
			if pos < len(raw) && raw[pos] == ',' {
				pos++
			}
		}
		return n
	}
	return 0
}

func skipJSONSpace(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// ---------- handlers ----------

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"version": msffi.Version(),
	})
}

func (s *Server) metricsHandler() http.Handler {
	return promhttp.HandlerFor(s.metrics.registry, promhttp.HandlerOpts{DisableCompression: true})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.metricsHandler().ServeHTTP(w, r)
}

func (s *Server) handleCreateTable(w http.ResponseWriter, r *http.Request) {
	data, e := readBody(w, r, s.cfg.MaxBodyBytes)
	if e != nil {
		writeError(w, r, e)
		return
	}
	var raw json.RawMessage
	if e := decodeStrict(data, &raw); e != nil {
		writeError(w, r, e)
		return
	}
	name, e := s.AddTableSchema(raw)
	if e != nil {
		writeError(w, r, e)
		return
	}
	gen := uint64(0)
	if g, err := s.engine.Generation(); err == nil {
		gen = g
		s.metrics.engineStats.setGeneration(g)
	}
	writeJSON(w, http.StatusCreated, map[string]any{"table": name, "generation": gen})
}

// AddTableSchema validates a schema JSON document, creates the table in the
// engine and records its index metadata for stats responses.
func (s *Server) AddTableSchema(schemaJSON []byte) (string, *APIError) {
	var meta schemaWire
	if err := json.Unmarshal(schemaJSON, &meta); err != nil {
		return "", apiErr(http.StatusBadRequest, "schema_error", "invalid schema JSON: "+err.Error())
	}
	if err := validateTableName(meta.Name); err != nil {
		return "", apiErr(http.StatusBadRequest, "invalid_table", err.Error())
	}
	for _, col := range meta.Columns {
		if err := validateColumnName(col.Name); err != nil {
			return "", apiErr(http.StatusBadRequest, "schema_error", "invalid column name: "+err.Error())
		}
	}
	if err := s.engine.CreateTable(string(schemaJSON)); err != nil {
		return "", mapEngineError(err, http.StatusBadRequest)
	}
	idx := &indexesMeta{
		Primary: parsePrimaryKey(meta.PrimaryKey),
		Cluster: make([]clusterIndexMeta, 0, len(meta.ClusterKeys)),
		Bitmap:  append([]string{}, meta.BitmapColumns...),
	}
	if idx.Primary == nil {
		idx.Primary = []string{}
	}
	for _, ck := range meta.ClusterKeys {
		hash := append([]string{}, ck.HashColumns...)
		cluster := append([]string{}, ck.ClusterColumns...)
		if hash == nil {
			hash = []string{}
		}
		if cluster == nil {
			cluster = []string{}
		}
		idx.Cluster = append(idx.Cluster, clusterIndexMeta{
			HashColumns:    hash,
			ClusterColumns: cluster,
			Reversed:       ck.Reversed,
		})
	}
	s.schemasMu.Lock()
	s.schemas[meta.Name] = idx
	s.schemasMu.Unlock()
	return meta.Name, nil
}

type schemaWire struct {
	Name    string `json:"name"`
	Columns []struct {
		Name string `json:"name"`
	} `json:"columns"`
	PrimaryKey  json.RawMessage `json:"primary_key"`
	ClusterKeys []struct {
		HashColumns    []string `json:"hash_columns"`
		ClusterColumns []string `json:"cluster_columns"`
		Reversed       bool     `json:"reversed"`
	} `json:"cluster_keys"`
	BitmapColumns []string `json:"bitmap_columns"`
}

func parsePrimaryKey(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return []string{}
	}
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		if one == "" {
			return []string{}
		}
		return []string{one}
	}
	var many []string
	if err := json.Unmarshal(raw, &many); err == nil {
		return append([]string{}, many...)
	}
	return []string{}
}

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	table := r.PathValue("table")
	if err := validateTableName(table); err != nil {
		writeError(w, r, apiErr(http.StatusBadRequest, "invalid_table", err.Error()))
		return
	}
	data, e := readBody(w, r, s.cfg.MaxBodyBytes)
	if e != nil {
		writeError(w, r, e)
		return
	}
	var batch msffi.Batch
	if e := decodeStrict(data, &batch); e != nil {
		writeError(w, r, e)
		return
	}
	if batch.Ops == nil {
		writeError(w, r, apiErr(http.StatusBadRequest, "invalid_batch", "'ops' array is required"))
		return
	}
	for i, op := range batch.Ops {
		switch op.Op {
		case "upsert":
			if len(op.Row) == 0 {
				writeError(w, r, apiErr(http.StatusBadRequest, "invalid_batch",
					fmt.Sprintf("ops[%d]: upsert requires 'row'", i)))
				return
			}
		case "delete":
			if len(op.Key) == 0 {
				writeError(w, r, apiErr(http.StatusBadRequest, "invalid_batch",
					fmt.Sprintf("ops[%d]: delete requires 'key'", i)))
				return
			}
		default:
			writeError(w, r, apiErr(http.StatusBadRequest, "invalid_batch",
				fmt.Sprintf("ops[%d]: unknown op %q (expected 'upsert' or 'delete')", i, op.Op)))
			return
		}
	}
	if err := s.engine.ApplyBatchJSON(table, data); err != nil {
		writeError(w, r, mapEngineError(err, http.StatusBadRequest))
		return
	}
	gen := uint64(0)
	if g, err := s.engine.Generation(); err == nil {
		gen = g
		s.metrics.engineStats.setGeneration(g)
	}
	s.metrics.batchRows.Add(float64(len(batch.Ops)))
	writeJSON(w, http.StatusOK, map[string]any{
		"table":      table,
		"applied":    len(batch.Ops),
		"generation": gen,
	})
}

type arrayQueryResponse struct {
	IDs     []uint32            `json:"ids"`
	Rows    [][]json.RawMessage `json:"rows"`
	Explain json.RawMessage     `json:"explain,omitempty"`
}

type queryWorkerResult struct {
	raw []byte
	err error
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	data, e := readBody(w, r, s.cfg.MaxBodyBytes)
	if e != nil {
		writeError(w, r, e)
		return
	}
	var req msffi.QueryRequest
	if e := decodeStrict(data, &req); e != nil {
		writeError(w, r, e)
		return
	}
	if e := s.validateQuery(&req); e != nil {
		writeError(w, r, e)
		return
	}
	arrays := req.Format == "arrays"
	reqJSON := data
	if arrays {
		req.Format = "rows"
		var err error
		reqJSON, err = json.Marshal(&req)
		if err != nil {
			writeError(w, r, apiErr(http.StatusInternalServerError, "internal_error", "encode query: "+err.Error()))
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.QueryTimeout)
	defer cancel()
	if ctx.Err() != nil {
		writeError(w, r, apiErr(http.StatusGatewayTimeout, "timeout", "query timeout exceeded"))
		return
	}
	select {
	case s.sem <- struct{}{}:
	default:
		w.Header().Set("Retry-After", "1")
		writeError(w, r, apiErr(http.StatusTooManyRequests, "load_shedding",
			"too many concurrent queries; retry later"))
		return
	}

	ch := make(chan queryWorkerResult, 1)
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic recovered in query worker",
					"request_id", requestIDFromContext(ctx),
					"panic", fmt.Sprint(rec),
					"stack", string(debug.Stack()),
				)
				ch <- queryWorkerResult{err: &msffi.EngineError{
					Code:    msffi.CodePanic,
					Message: fmt.Sprintf("query worker panic: %v", rec),
				}}
			}
			<-s.sem
		}()
		if s.cfg.BeforeQuery != nil {
			s.cfg.BeforeQuery(ctx)
		}
		raw, err := s.engine.QueryRawJSON(reqJSON)
		ch <- queryWorkerResult{raw: raw, err: err}
	}()

	var res queryWorkerResult
	select {
	case res = <-ch:
	case <-ctx.Done():
		writeError(w, r, apiErr(http.StatusGatewayTimeout, "timeout",
			fmt.Sprintf("query exceeded %s; the engine call is bounded by the worker semaphore", s.cfg.QueryTimeout)))
		return
	}
	if res.err != nil {
		writeError(w, r, mapEngineError(res.err, http.StatusInternalServerError))
		return
	}
	if len(res.raw) == 0 {
		writeError(w, r, apiErr(http.StatusInternalServerError, "internal_error", "empty query response"))
		return
	}
	s.metrics.queryRows.Observe(float64(countRawIDs(res.raw)))
	if arrays {
		var resp msffi.QueryResponse
		if err := json.Unmarshal(res.raw, &resp); err != nil {
			writeError(w, r, apiErr(http.StatusInternalServerError, "internal_error", "decode query response: "+err.Error()))
			return
		}
		rows := make([][]json.RawMessage, 0, len(resp.Rows))
		for _, row := range resp.Rows {
			out := make([]json.RawMessage, len(req.Select))
			for i, sel := range req.Select {
				if v, ok := row[sel]; ok && len(v) > 0 {
					out[i] = v
				} else {
					out[i] = json.RawMessage("null")
				}
			}
			rows = append(rows, out)
		}
		writeJSON(w, http.StatusOK, arrayQueryResponse{
			IDs:     resp.IDs,
			Rows:    rows,
			Explain: resp.Explain,
		})
		return
	}
	writeRawJSON(w, http.StatusOK, res.raw)
}

type tableStatsResponse struct {
	Table             string       `json:"table"`
	Rows              int          `json:"rows"`
	Generation        uint64       `json:"generation"`
	MemoryUsage       uint64       `json:"memory_usage"`
	UniqueMemoryUsage uint64       `json:"unique_memory_usage"`
	SharedMemoryUsage uint64       `json:"shared_memory_usage"`
	LiveSnapshots     int          `json:"live_snapshots"`
	StaleSnapshots    int          `json:"stale_snapshots"`
	AppliedBatches    uint64       `json:"applied_batches"`
	Indexes           *indexesMeta `json:"indexes,omitempty"`
}

func (s *Server) handleTableStats(w http.ResponseWriter, r *http.Request) {
	table := r.PathValue("table")
	if err := validateTableName(table); err != nil {
		writeError(w, r, apiErr(http.StatusBadRequest, "invalid_table", err.Error()))
		return
	}
	st, err := s.engine.Stats()
	if err != nil {
		writeError(w, r, mapEngineError(err, http.StatusInternalServerError))
		return
	}
	s.metrics.engineStats.updateFromStats(st)
	rows, ok := st.TableLiveRows[table]
	if !ok {
		writeError(w, r, apiErr(http.StatusNotFound, "table_not_found",
			fmt.Sprintf("table '%s' not found", table)))
		return
	}
	s.schemasMu.RLock()
	idx := s.schemas[table]
	s.schemasMu.RUnlock()
	writeJSON(w, http.StatusOK, tableStatsResponse{
		Table:             table,
		Rows:              rows,
		Generation:        st.Generation,
		MemoryUsage:       st.MemoryUsage,
		UniqueMemoryUsage: st.UniqueMemoryUsage,
		SharedMemoryUsage: st.SharedMemoryUsage,
		LiveSnapshots:     st.LiveSnapshots,
		StaleSnapshots:    st.StaleSnapshots,
		AppliedBatches:    st.AppliedBatches,
		Indexes:           idx,
	})
}

// ---------- validation ----------

func validateTableName(name string) error {
	if name == "" {
		return errors.New("table name must not be empty")
	}
	if len(name) > 128 {
		return errors.New("table name is too long")
	}
	if !isIdentStart(rune(name[0])) {
		return fmt.Errorf("invalid table name %q", name)
	}
	for _, c := range name[1:] {
		if !isIdentPart(c) {
			return fmt.Errorf("invalid table name %q", name)
		}
	}
	return nil
}

func validateColumnName(name string) error {
	if name == "" {
		return errors.New("column name must not be empty")
	}
	if len(name) > 128 {
		return errors.New("column name is too long")
	}
	if !isIdentStart(rune(name[0])) {
		return fmt.Errorf("invalid column name %q", name)
	}
	for _, c := range name[1:] {
		if !isIdentPart(c) {
			return fmt.Errorf("invalid column name %q", name)
		}
	}
	return nil
}

func isIdentStart(c rune) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentPart(c rune) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '-'
}

func validateColumnRef(ref string) error {
	if ref == "" {
		return errors.New("column reference must not be empty")
	}
	parts := strings.Split(ref, ".")
	if len(parts) > 2 {
		return fmt.Errorf("invalid column reference %q", ref)
	}
	for _, p := range parts {
		if err := validateColumnName(p); err != nil {
			return fmt.Errorf("invalid column reference %q", ref)
		}
	}
	return nil
}

func (s *Server) validateQuery(req *msffi.QueryRequest) *APIError {
	if err := validateTableName(req.Table); err != nil {
		return apiErr(http.StatusBadRequest, "invalid_table", err.Error())
	}
	if req.Offset < 0 {
		return apiErr(http.StatusBadRequest, "invalid_query", "offset must be >= 0")
	}
	if req.Limit != nil {
		if *req.Limit < 0 {
			return apiErr(http.StatusBadRequest, "invalid_limit", "limit must be >= 0")
		}
		if *req.Limit > s.cfg.MaxLimit {
			return apiErr(http.StatusBadRequest, "limit_exceeded",
				fmt.Sprintf("limit %d exceeds maximum %d", *req.Limit, s.cfg.MaxLimit))
		}
	}
	for i := range req.Filters {
		if err := validateFilter(req.Filters[i]); err != nil {
			return apiErr(http.StatusBadRequest, "invalid_filter",
				fmt.Sprintf("filters[%d]: %s", i, err))
		}
	}
	if req.Join != nil {
		if err := validateTableName(req.Join.Table); err != nil {
			return apiErr(http.StatusBadRequest, "invalid_query", "join table: "+err.Error())
		}
		if req.Join.Kind != "" && req.Join.Kind != "inner" && req.Join.Kind != "left" {
			return apiErr(http.StatusBadRequest, "invalid_query",
				fmt.Sprintf("join kind %q must be 'inner' or 'left'", req.Join.Kind))
		}
		if len(req.Join.On) == 0 {
			return apiErr(http.StatusBadRequest, "invalid_query", "join 'on' must not be empty")
		}
		for k, v := range req.Join.On {
			if err := validateColumnRef(k); err != nil {
				return apiErr(http.StatusBadRequest, "invalid_query", "join on key: "+err.Error())
			}
			if err := validateColumnRef(v); err != nil {
				return apiErr(http.StatusBadRequest, "invalid_query", "join on value: "+err.Error())
			}
		}
		for i := range req.Join.Filters {
			if err := validateFilter(req.Join.Filters[i]); err != nil {
				return apiErr(http.StatusBadRequest, "invalid_filter",
					fmt.Sprintf("join.filters[%d]: %s", i, err))
			}
		}
	}
	for i, sel := range req.Select {
		if err := validateColumnRef(sel); err != nil {
			return apiErr(http.StatusBadRequest, "invalid_query",
				fmt.Sprintf("select[%d]: %s", i, err))
		}
	}
	switch req.Format {
	case "", "ids", "rows":
	case "arrays":
		if len(req.Select) == 0 {
			return apiErr(http.StatusBadRequest, "invalid_format",
				"format 'arrays' requires a non-empty 'select' list")
		}
	default:
		return apiErr(http.StatusBadRequest, "invalid_format",
			fmt.Sprintf("format %q must be 'ids', 'rows' or 'arrays'", req.Format))
	}
	return nil
}

func validateFilter(f msffi.Filter) error {
	switch col := f.Col.(type) {
	case string:
		if err := validateColumnRef(col); err != nil {
			return err
		}
	case []any:
		if len(col) == 0 {
			return errors.New("col array must not be empty")
		}
		for _, item := range col {
			s, ok := item.(string)
			if !ok {
				return errors.New("col array must contain strings")
			}
			if err := validateColumnRef(s); err != nil {
				return err
			}
		}
	default:
		return errors.New("col must be a string or an array of strings")
	}
	switch f.Op {
	case "eq", "neq":
		if len(f.Value) == 0 {
			return fmt.Errorf("op %q requires 'value'", f.Op)
		}
		var v any
		if err := json.Unmarshal(f.Value, &v); err != nil {
			return fmt.Errorf("invalid value: %v", err)
		}
		if v == nil {
			return fmt.Errorf("op %q requires a non-null 'value'", f.Op)
		}
	case "in":
		if len(f.Value) == 0 {
			return errors.New("op \"in\" requires 'value' array")
		}
		var arr []json.RawMessage
		if err := json.Unmarshal(f.Value, &arr); err != nil || arr == nil {
			return errors.New("op \"in\" requires an array 'value'")
		}
	case "range":
		if len(f.Value) == 0 {
			return errors.New("op \"range\" requires [lo, hi] 'value'")
		}
		var arr []json.RawMessage
		if err := json.Unmarshal(f.Value, &arr); err != nil || len(arr) != 2 {
			return errors.New("op \"range\" requires a two-element [lo, hi] 'value'")
		}
	default:
		return fmt.Errorf("unknown op %q (expected eq, neq, in or range)", f.Op)
	}
	return nil
}
