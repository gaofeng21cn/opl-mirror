package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"opl-mirror/internal/cache"
	"opl-mirror/internal/config"
	"opl-mirror/internal/guardrails"
	"opl-mirror/internal/prewarm"
	"opl-mirror/internal/router"
	"opl-mirror/internal/server"
)

func envString(def string, keys ...string) string {
	if v := config.FirstNonEmptyEnv(keys...); v != "" {
		return v
	}
	return def
}

func envInt64(def int64, keys ...string) int64 {
	if v := config.FirstNonEmptyEnv(keys...); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envInt(def int, keys ...string) int {
	if v := config.FirstNonEmptyEnv(keys...); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(def bool, keys ...string) bool {
	if v := config.FirstNonEmptyEnv(keys...); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envDuration(def time.Duration, keys ...string) time.Duration {
	if v := config.FirstNonEmptyEnv(keys...); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func readOptionalSecret(inlineVal, filePath string) (string, error) {
	if s := strings.TrimSpace(inlineVal); s != "" {
		return s, nil
	}
	fp := strings.TrimSpace(filePath)
	if fp == "" {
		return "", nil
	}
	raw, err := os.ReadFile(fp)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func main() {
	var (
		listenAddr          string
		cacheDir            string
		routesFile          string
		hotMaxBytes         int64
		heavyMaxBytes       int64
		totalMaxBytes       int64
		minFreeBytes        int64
		keepVersions        int
		enableSWR           bool
		warmOnRange         bool
		accelRedirectPrefix string
		egressLimitMbps     int
		maxConnsPerIP       int
		prewarmEnabled      bool
		prewarmInterval     time.Duration
		prewarmLead         time.Duration
		prewarmDebounce     time.Duration
		prewarmWorkers      int
		prewarmToken        string
		prewarmTokenFile    string
		githubToken         string
		githubTokenFile     string
		validateOnly        bool
	)

	flag.StringVar(&listenAddr, "listen", envString("127.0.0.1:18080", "OPL_MIRROR_LISTEN", "DL_CACHE_LISTEN", "OPL_DL_LISTEN"), "TCP listen address")
	flag.StringVar(&cacheDir, "cache-dir", envString("./var/opl-mirror", "OPL_MIRROR_DIR", "DL_CACHE_DIR", "OPL_DL_CACHE_DIR"), "On-disk cache directory")
	defaultRoutes := envString("", "OPL_MIRROR_ROUTES_FILE", "DL_CACHE_ROUTES_FILE", "OPL_DL_ROUTES_FILE")
	flag.StringVar(&routesFile, "routes-file", defaultRoutes, "Path to routes JSON file (opl_mirror_routes.v2)")
	flag.StringVar(&routesFile, "routes", defaultRoutes, "Alias for -routes-file")
	flag.Int64Var(&hotMaxBytes, "hot-max-bytes", envInt64(cache.DefaultHotMaxBytes, "OPL_MIRROR_HOT_MAX_BYTES", "DL_CACHE_HOT_MAX_BYTES", "OPL_DL_HOT_MAX_BYTES"), "Hot tier maximum bytes")
	flag.Int64Var(&heavyMaxBytes, "heavy-max-bytes", envInt64(cache.DefaultHeavyMaxBytes, "OPL_MIRROR_HEAVY_MAX_BYTES", "DL_CACHE_HEAVY_MAX_BYTES", "OPL_DL_HEAVY_MAX_BYTES"), "Heavy tier maximum bytes")
	flag.Int64Var(&totalMaxBytes, "max-bytes", envInt64(0, "OPL_MIRROR_MAX_BYTES", "DL_CACHE_MAX_BYTES", "OPL_DL_MAX_BYTES"), "Combined cache cap override (0 uses hot+heavy)")
	flag.Int64Var(&minFreeBytes, "min-free-bytes", envInt64(cache.DefaultMinFreeBytes, "OPL_MIRROR_MIN_FREE_BYTES", "DL_CACHE_MIN_FREE_BYTES", "OPL_DL_MIN_FREE_BYTES"), "Minimum free filesystem bytes before pausing writes")
	flag.IntVar(&keepVersions, "keep-versions", envInt(cache.DefaultKeepVersions, "OPL_MIRROR_KEEP_VERSIONS", "DL_CACHE_KEEP_VERSIONS", "OPL_DL_KEEP_VERSIONS"), "Keep latest N versions per release/package family")
	flag.BoolVar(&enableSWR, "swr", envBool(true, "OPL_MIRROR_SWR", "DL_CACHE_SWR", "OPL_DL_SWR"), "Enable stale-while-revalidate for mutable manifests")
	flag.BoolVar(&warmOnRange, "warm-on-range", envBool(true, "OPL_MIRROR_WARM_ON_RANGE", "DL_CACHE_WARM_ON_RANGE", "OPL_DL_WARM_ON_RANGE"), "Trigger background full-file warm on HTTP Range misses")
	flag.StringVar(&accelRedirectPrefix, "accel-redirect-prefix", envString("", "OPL_MIRROR_ACCEL_REDIRECT_PREFIX", "DL_CACHE_ACCEL_REDIRECT_PREFIX", "OPL_DL_ACCEL_REDIRECT_PREFIX"), "Optional Nginx internal prefix for X-Accel-Redirect offload")
	defaultEgress := envInt(guardrails.DefaultEgressLimitMbps, "OPL_MIRROR_EGRESS_LIMIT_MBPS", "DL_CACHE_EGRESS_LIMIT_MBPS", "OPL_DL_EGRESS_LIMIT_MBPS", "OPL_DL_EGRESS_MBPS")
	flag.IntVar(&egressLimitMbps, "egress-limit-mbps", defaultEgress, "Global egress bandwidth limit in Mbps (0 disables)")
	flag.IntVar(&egressLimitMbps, "egress-mbps", defaultEgress, "Alias for -egress-limit-mbps")
	flag.IntVar(&maxConnsPerIP, "max-conns-per-ip", envInt(guardrails.DefaultMaxConnsPerIP, "OPL_MIRROR_MAX_CONNS_PER_IP", "DL_CACHE_MAX_CONNS_PER_IP", "OPL_DL_MAX_CONNS_PER_IP"), "Maximum concurrent downloads per client IP (0 disables)")
	flag.BoolVar(&prewarmEnabled, "prewarm", envBool(true, "OPL_MIRROR_PREWARM", "DL_CACHE_PREWARM", "OPL_DL_PREWARM"), "Enable proactive background prewarm coordinator")
	flag.DurationVar(&prewarmInterval, "prewarm-interval", envDuration(prewarm.DefaultInterval, "OPL_MIRROR_PREWARM_INTERVAL", "DL_CACHE_PREWARM_INTERVAL", "OPL_DL_PREWARM_INTERVAL"), "Periodic prewarm interval")
	flag.DurationVar(&prewarmLead, "prewarm-lead", envDuration(prewarm.DefaultLead, "OPL_MIRROR_PREWARM_LEAD", "DL_CACHE_PREWARM_LEAD", "OPL_DL_PREWARM_LEAD"), "TTL lead window before proactive renewal")
	flag.DurationVar(&prewarmDebounce, "prewarm-debounce", envDuration(prewarm.DefaultDebounce, "OPL_MIRROR_PREWARM_DEBOUNCE", "DL_CACHE_PREWARM_DEBOUNCE", "OPL_DL_PREWARM_DEBOUNCE"), "Debounce window for async /_/prewarm webhooks")
	flag.IntVar(&prewarmWorkers, "prewarm-workers", envInt(prewarm.DefaultWorkers, "OPL_MIRROR_PREWARM_WORKERS", "DL_CACHE_PREWARM_WORKERS", "OPL_DL_PREWARM_WORKERS"), "Bounded worker pool concurrency for prewarm sweeps")
	flag.StringVar(&prewarmToken, "prewarm-token", envString("", "OPL_MIRROR_PREWARM_TOKEN", "DL_CACHE_PREWARM_TOKEN", "OPL_DL_PREWARM_TOKEN"), "Bearer token for remote POST /_/prewarm triggers")
	flag.StringVar(&prewarmTokenFile, "prewarm-token-file", envString("", "OPL_MIRROR_PREWARM_TOKEN_FILE", "DL_CACHE_PREWARM_TOKEN_FILE", "OPL_DL_PREWARM_TOKEN_FILE"), "File containing Bearer token for POST /_/prewarm")
	flag.StringVar(&githubToken, "github-token", envString("", "OPL_MIRROR_GITHUB_TOKEN", "DL_CACHE_GITHUB_TOKEN", "OPL_DL_GITHUB_TOKEN", "OPL_GITHUB_READONLY_TOKEN"), "Optional read-only GitHub API token (5,000 req/hr)")
	flag.StringVar(&githubTokenFile, "github-token-file", envString("", "OPL_MIRROR_GITHUB_TOKEN_FILE", "DL_CACHE_GITHUB_TOKEN_FILE", "OPL_DL_GITHUB_TOKEN_FILE"), "File containing optional read-only GitHub API token")
	flag.BoolVar(&validateOnly, "validate-routes", false, "Validate routes configuration and exit 0")
	flag.Parse()

	upstreams := config.DefaultUpstreamsFromEnv()
	var cfg config.File
	var source string
	var err error
	if strings.TrimSpace(routesFile) != "" {
		source = strings.TrimSpace(routesFile)
		cfg, err = config.LoadFile(source)
	} else {
		source = "embedded"
		cfg, err = config.DefaultEmbedded()
	}
	if err != nil {
		log.Fatalf("failed to load routes (%s): %v", source, err)
	}
	config.ApplyUpstreams(&cfg, upstreams)
	compiled, err := config.Compile(cfg, source)
	if err != nil {
		log.Fatalf("failed to compile routes (%s): %v", source, err)
	}
	if validateOnly {
		fmt.Printf("OK: compiled %d routes across %d products from %s\n", len(compiled.Routes), len(compiled.Products), source)
		return
	}

	resolvedPrewarmTok, err := readOptionalSecret(prewarmToken, prewarmTokenFile)
	if err != nil {
		log.Fatalf("failed to read prewarm token: %v", err)
	}
	resolvedGitHubTok, err := readOptionalSecret(githubToken, githubTokenFile)
	if err != nil {
		log.Fatalf("failed to read github token: %v", err)
	}

	store, err := cache.NewStore(cacheDir, cache.Options{
		TotalMaxBytes:       totalMaxBytes,
		HotMaxBytes:         hotMaxBytes,
		HeavyMaxBytes:       heavyMaxBytes,
		MinFreeBytes:        minFreeBytes,
		EnableSWR:           enableSWR,
		EnableRangeWarm:     warmOnRange,
		KeepVersions:        keepVersions,
		GitHubToken:         resolvedGitHubTok,
		AccelRedirectPrefix: accelRedirectPrefix,
	}, compiled)
	if err != nil {
		log.Fatalf("failed to initialize cache store: %v", err)
	}
	defer store.Close()

	rt := router.New(store)
	coord := prewarm.NewCoordinator(store, rt, prewarm.Options{
		Enabled:  prewarmEnabled,
		Interval: prewarmInterval,
		Lead:     prewarmLead,
		Debounce: prewarmDebounce,
		Token:    resolvedPrewarmTok,
		Workers:  prewarmWorkers,
	})
	coord.Start()
	defer coord.Stop()

	srv := server.New(store, rt, coord, server.Options{
		RoutesFile:      strings.TrimSpace(routesFile),
		Upstreams:       upstreams,
		EgressLimitMbps: egressLimitMbps,
		MaxConnsPerIP:   maxConnsPerIP,
	})

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           srv,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	stopReconcile := make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-stopReconcile:
				return
			case <-ticker.C:
				store.RecountAndEvict()
			}
		}
	}()

	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	go func() {
		for range sighupCh {
			if rerr := srv.ReloadRoutesFromFile(); rerr != nil {
				log.Printf("ERROR SIGHUP routes reload failed: %v", rerr)
			} else {
				cc := store.CurrentConfig()
				log.Printf("INFO SIGHUP reloaded %d routes from %s", len(cc.Routes), cc.Source)
			}
		}
	}()

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-shutdownCh
		log.Printf("INFO received %s, shutting down opl-mirror...", sig)
		close(stopReconcile)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	}()

	log.Printf("INFO opl-mirror listening on %s (routes=%d source=%s cache=%s)",
		listenAddr, len(compiled.Routes), source, cacheDir)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server failed: %v", err)
	}
}
