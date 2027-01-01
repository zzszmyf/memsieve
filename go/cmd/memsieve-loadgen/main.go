// Command memsieve-loadgen is a concurrent HTTP load generator that reports
// p50/p90/p99/p999 latency percentiles from HDR histograms.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
)

// Config controls one loadgen run.
type Config struct {
	URL         string
	Query       []byte
	Concurrency int
	Requests    int
	Warmup      int
	Timeout     time.Duration
}

// LatencyUs holds latency percentiles in microseconds.
type LatencyUs struct {
	Min  int64 `json:"min_us"`
	Mean int64 `json:"mean_us"`
	P50  int64 `json:"p50_us"`
	P90  int64 `json:"p90_us"`
	P99  int64 `json:"p99_us"`
	P999 int64 `json:"p999_us"`
	Max  int64 `json:"max_us"`
}

// LatencyMs holds the same percentiles in milliseconds.
type LatencyMs struct {
	Min  float64 `json:"min_ms"`
	Mean float64 `json:"mean_ms"`
	P50  float64 `json:"p50_ms"`
	P90  float64 `json:"p90_ms"`
	P99  float64 `json:"p99_ms"`
	P999 float64 `json:"p999_ms"`
	Max  float64 `json:"max_ms"`
}

// Summary is the JSON/human result of a loadgen run.
type Summary struct {
	URL         string    `json:"url"`
	Concurrency int       `json:"concurrency"`
	Requests    int       `json:"requests"`
	Warmup      int       `json:"warmup"`
	Errors      int       `json:"errors"`
	ErrorRate   float64   `json:"error_rate"`
	ErrorSample string    `json:"error_sample,omitempty"`
	DurationMs  float64   `json:"duration_ms"`
	Throughput  float64   `json:"throughput_rps"`
	LatencyUs   LatencyUs `json:"latency_us"`
	LatencyMs   LatencyMs `json:"latency_ms"`
}

const (
	histLowest  = int64(1)
	histHighest = int64(60_000_000) // 60 seconds in microseconds
	histDigits  = 3
)

// newHistogram creates a microsecond-resolution HDR histogram up to 60s.
func newHistogram() *hdrhistogram.Histogram {
	return hdrhistogram.New(histLowest, histHighest, histDigits)
}

func summarizeHistogram(h *hdrhistogram.Histogram) (LatencyUs, LatencyMs) {
	us := LatencyUs{
		Min:  h.Min(),
		Mean: int64(h.Mean()),
		P50:  h.ValueAtPercentile(50),
		P90:  h.ValueAtPercentile(90),
		P99:  h.ValueAtPercentile(99),
		P999: h.ValueAtPercentile(99.9),
		Max:  h.Max(),
	}
	if h.TotalCount() == 0 {
		us = LatencyUs{}
	}
	ms := LatencyMs{
		Min:  float64(us.Min) / 1000,
		Mean: float64(us.Mean) / 1000,
		P50:  float64(us.P50) / 1000,
		P90:  float64(us.P90) / 1000,
		P99:  float64(us.P99) / 1000,
		P999: float64(us.P999) / 1000,
		Max:  float64(us.Max) / 1000,
	}
	return us, ms
}

type workerStats struct {
	hist        *hdrhistogram.Histogram
	errors      int
	errorSample string
}

func newHTTPClient(cfg Config) *http.Client {
	tr := &http.Transport{
		MaxIdleConns:        cfg.Concurrency,
		MaxIdleConnsPerHost: cfg.Concurrency,
		MaxConnsPerHost:     cfg.Concurrency,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  true,
	}
	return &http.Client{Transport: tr, Timeout: cfg.Timeout}
}

func doRequest(ctx context.Context, client *http.Client, cfg Config) (time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL, bytes.NewReader(cfg.Query))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return time.Since(start), err
	}
	// Drain the body so the connection can be reused.
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	d := time.Since(start)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return d, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return d, nil
}

// runLoadgen executes warmup and measured requests against cfg.URL.
func runLoadgen(ctx context.Context, cfg Config) (Summary, error) {
	if cfg.URL == "" {
		return Summary{}, errors.New("url must not be empty")
	}
	if len(cfg.Query) == 0 {
		return Summary{}, errors.New("query must not be empty")
	}
	if cfg.Concurrency <= 0 {
		return Summary{}, fmt.Errorf("concurrency must be >= 1, got %d", cfg.Concurrency)
	}
	if cfg.Requests <= 0 {
		return Summary{}, fmt.Errorf("requests must be >= 1, got %d", cfg.Requests)
	}
	if cfg.Warmup < 0 {
		return Summary{}, fmt.Errorf("warmup must be >= 0, got %d", cfg.Warmup)
	}
	if cfg.Timeout <= 0 {
		return Summary{}, fmt.Errorf("timeout must be > 0, got %s", cfg.Timeout)
	}

	client := newHTTPClient(cfg)
	defer client.CloseIdleConnections()

	stats := make([]workerStats, cfg.Concurrency)
	for i := range stats {
		stats[i].hist = newHistogram()
	}

	// Warmup phase: run cfg.Warmup requests across all workers, recording
	// nothing, then barrier before the measured phase.
	if cfg.Warmup > 0 {
		var warmIdx atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < cfg.Concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					if warmIdx.Add(1) > int64(cfg.Warmup) {
						return
					}
					if ctx.Err() != nil {
						return
					}
					_, _ = doRequest(ctx, client, cfg)
				}
			}()
		}
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return Summary{}, err
		}
	}

	var nextIdx atomic.Int64
	var wg sync.WaitGroup
	startBarrier := make(chan struct{})
	start := time.Now()
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func(ws *workerStats) {
			defer wg.Done()
			<-startBarrier
			for {
				if nextIdx.Add(1) > int64(cfg.Requests) {
					return
				}
				if ctx.Err() != nil {
					return
				}
				d, err := doRequest(ctx, client, cfg)
				us := d.Microseconds()
				if us < histLowest {
					us = histLowest
				}
				if us > histHighest {
					us = histHighest
				}
				_ = ws.hist.RecordValue(us)
				if err != nil {
					ws.errors++
					if ws.errorSample == "" {
						ws.errorSample = err.Error()
					}
				}
			}
		}(&stats[w])
	}
	close(startBarrier)
	wg.Wait()
	elapsed := time.Since(start)
	if err := ctx.Err(); err != nil {
		return Summary{}, err
	}

	total := newHistogram()
	var sumErrs int
	var errSample string
	for i := range stats {
		total.Merge(stats[i].hist)
		sumErrs += stats[i].errors
		if errSample == "" && stats[i].errorSample != "" {
			errSample = stats[i].errorSample
		}
	}
	latUs, latMs := summarizeHistogram(total)
	completed := int(total.TotalCount())
	durationMs := float64(elapsed.Microseconds()) / 1000.0
	var throughput float64
	if elapsed > 0 {
		throughput = float64(completed) / elapsed.Seconds()
	}
	errRate := 0.0
	if completed > 0 {
		errRate = float64(sumErrs) / float64(completed)
	}
	return Summary{
		URL:         cfg.URL,
		Concurrency: cfg.Concurrency,
		Requests:    completed,
		Warmup:      cfg.Warmup,
		Errors:      sumErrs,
		ErrorRate:   errRate,
		ErrorSample: errSample,
		DurationMs:  durationMs,
		Throughput:  throughput,
		LatencyUs:   latUs,
		LatencyMs:   latMs,
	}, nil
}

// runLoadgenWithTimeout wraps runLoadgen with a ctx cancellation.
func runLoadgenWithTimeout(ctx context.Context, cfg Config) (Summary, error) {
	cfgCtx, cancel := context.WithTimeout(ctx, cfg.Timeout*time.Duration(cfg.Requests+cfg.Warmup+1))
	defer cancel()
	return runLoadgen(cfgCtx, cfg)
}

func formatSummary(s Summary) string {
	return fmt.Sprintf(
		"loadgen url=%s c=%d n=%d warmup=%d errors=%d (%.2f%%) duration=%.1fms rps=%.0f\n"+
			"  latency us: p50=%d p90=%d p99=%d p999=%d mean=%d min=%d max=%d\n"+
			"  latency ms: p50=%.3f p90=%.3f p99=%.3f p999=%.3f mean=%.3f min=%.3f max=%.3f",
		s.URL, s.Concurrency, s.Requests, s.Warmup, s.Errors, s.ErrorRate*100,
		s.DurationMs, s.Throughput,
		s.LatencyUs.P50, s.LatencyUs.P90, s.LatencyUs.P99, s.LatencyUs.P999,
		s.LatencyUs.Mean, s.LatencyUs.Min, s.LatencyUs.Max,
		s.LatencyMs.P50, s.LatencyMs.P90, s.LatencyMs.P99, s.LatencyMs.P999,
		s.LatencyMs.Mean, s.LatencyMs.Min, s.LatencyMs.Max,
	)
}

func parseFlags(args []string, stderr io.Writer) (Config, bool, error) {
	fs := flag.NewFlagSet("memsieve-loadgen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfg Config
	var queryFile, queryInline string
	var jsonOut bool
	fs.StringVar(&cfg.URL, "url", "http://127.0.0.1:8080/v1/query", "target HTTP endpoint")
	fs.StringVar(&queryFile, "query-file", "", "path to a JSON query request body")
	fs.StringVar(&queryInline, "query", "", "inline JSON query request body (overrides -query-file)")
	fs.IntVar(&cfg.Concurrency, "c", 1, "number of concurrent workers")
	fs.IntVar(&cfg.Requests, "n", 1000, "total measured requests")
	fs.IntVar(&cfg.Warmup, "warmup", 100, "total warmup requests (not measured)")
	fs.DurationVar(&cfg.Timeout, "timeout", 5*time.Second, "per-request timeout")
	fs.BoolVar(&jsonOut, "json", false, "print the JSON summary instead of the human summary")
	if err := fs.Parse(args); err != nil {
		return Config{}, false, err
	}
	if fs.NArg() > 0 {
		return Config{}, false, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	var query []byte
	switch {
	case queryInline != "":
		query = []byte(queryInline)
	case queryFile != "":
		data, err := os.ReadFile(queryFile)
		if err != nil {
			return Config{}, false, fmt.Errorf("read query file: %w", err)
		}
		query = bytes.TrimSpace(data)
	default:
		return Config{}, false, errors.New("one of -query-file or -query is required")
	}
	if len(query) == 0 {
		return Config{}, false, errors.New("query body is empty")
	}
	if !json.Valid(query) {
		return Config{}, false, errors.New("query body is not valid JSON")
	}
	cfg.Query = query
	return cfg, jsonOut, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg, jsonOut, err := parseFlags(os.Args[1:], os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "memsieve-loadgen: %v\n", err)
		os.Exit(2)
	}
	summary, err := runLoadgenWithTimeout(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "memsieve-loadgen: %v\n", err)
		os.Exit(1)
	}
	if jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(summary); err != nil {
			fmt.Fprintf(os.Stderr, "memsieve-loadgen: encode summary: %v\n", err)
			os.Exit(1)
		}
	} else {
		fmt.Fprintln(os.Stdout, formatSummary(summary))
	}
	if summary.Errors > 0 || summary.Requests == 0 {
		os.Exit(1)
	}
}
