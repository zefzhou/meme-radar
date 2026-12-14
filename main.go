package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/zefzhou/meme-radar/internal/algoclient"
	"github.com/zefzhou/meme-radar/internal/config"
	"github.com/zefzhou/meme-radar/internal/notify"
	"github.com/zefzhou/meme-radar/internal/okx"
	"github.com/zefzhou/meme-radar/internal/radar"
	"github.com/zefzhou/meme-radar/internal/store"
)

type queryStore interface {
	Ping(ctx context.Context) error
	QueryRadarEvents(ctx context.Context, filter store.EventFilter) ([]store.RadarEvent, error)
	QueryScorecard(ctx context.Context, runMode string, days int) ([]store.ScorecardRow, error)
}

type runtimeStatus struct {
	mu              sync.RWMutex
	lastPollAt      time.Time
	lastPollErr     string
	lastPollStats   radar.TickStats
	lastBackfillAt  time.Time
	lastBackfillErr string
	lastBackfill    store.BackfillStats
}

func (s *runtimeStatus) recordPoll(at time.Time, stats radar.TickStats, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastPollAt = at.UTC()
	s.lastPollStats = stats
	if err != nil {
		s.lastPollErr = err.Error()
	} else {
		s.lastPollErr = ""
	}
}

func (s *runtimeStatus) recordBackfill(at time.Time, stats store.BackfillStats, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastBackfillAt = at.UTC()
	s.lastBackfill = stats
	if err != nil {
		s.lastBackfillErr = err.Error()
	} else {
		s.lastBackfillErr = ""
	}
}

func (s *runtimeStatus) snapshot() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string]any{}
	if !s.lastPollAt.IsZero() {
		out["last_poll_at"] = s.lastPollAt.Format(time.RFC3339)
		out["last_poll_stats"] = map[string]int{
			"scanned":    s.lastPollStats.ScannedTokens,
			"triggered":  s.lastPollStats.Triggered,
			"suppressed": s.lastPollStats.Suppressed,
			"recorded":   s.lastPollStats.Recorded,
			"pushed":     s.lastPollStats.Pushed,
			"errors":     s.lastPollStats.Errors,
		}
	}
	if s.lastPollErr != "" {
		out["last_poll_error"] = s.lastPollErr
	}
	if !s.lastBackfillAt.IsZero() {
		out["last_backfill_at"] = s.lastBackfillAt.Format(time.RFC3339)
		out["last_backfill_stats"] = map[string]int{
			"checked_4h":  s.lastBackfill.Checked4h,
			"updated_4h":  s.lastBackfill.Updated4h,
			"checked_24h": s.lastBackfill.Checked24h,
			"updated_24h": s.lastBackfill.Updated24h,
		}
	}
	if s.lastBackfillErr != "" {
		out["last_backfill_error"] = s.lastBackfillErr
	}
	return out
}

type serverDeps struct {
	cfg    config.Config
	store  queryStore
	redis  *redis.Client
	status *runtimeStatus
	logger *slog.Logger
}

func newHTTPHandler(deps serverDeps) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		dbOK := true
		dbErr := ""
		if deps.store == nil {
			dbOK = false
			dbErr = "store not initialized"
		} else if err := deps.store.Ping(ctx); err != nil {
			dbOK = false
			dbErr = err.Error()
		}

		redisStatus := "disabled"
		if deps.redis != nil {
			if err := deps.redis.Ping(ctx).Err(); err != nil {
				redisStatus = "degraded"
			} else {
				redisStatus = "ok"
			}
		}

		body := map[string]any{
			"status":                  "ok",
			"service":                 "meme-radar",
			"version":                 deps.cfg.Server.Version,
			"timescale":               "ok",
			"redis":                   redisStatus,
			"enable_radar_poll":       deps.cfg.Radar.EnablePoll,
			"enable_outcome_backfill": deps.cfg.Radar.EnableOutcomeBackfill,
		}
		if deps.status != nil {
			body["workers"] = deps.status.snapshot()
		}
		if !dbOK {
			body["status"] = "unhealthy"
			body["timescale"] = "error"
			body["timescale_error"] = dbErr
			writeJSON(w, http.StatusServiceUnavailable, body)
			return
		}
		writeJSON(w, http.StatusOK, body)
	})

	mux.HandleFunc("GET /v1/radar/events", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		filter := store.EventFilter{
			RunMode:   strings.TrimSpace(q.Get("run_mode")),
			Track:     strings.TrimSpace(q.Get("track")),
			AttrLabel: strings.TrimSpace(q.Get("attr_label")),
			Token:     strings.TrimSpace(q.Get("token")),
		}
		if filter.Track != "" {
			filter.Track = config.NormalizeTrack(filter.Track)
		}
		if rawFrom := strings.TrimSpace(q.Get("from_ms")); rawFrom != "" {
			v, err := strconv.ParseInt(rawFrom, 10, 64)
			if err != nil || v < 0 {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid from_ms parameter"})
				return
			}
			filter.FromMs = v
		}
		if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
			v, err := strconv.Atoi(rawLimit)
			if err != nil || v <= 0 {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid limit parameter"})
				return
			}
			filter.Limit = v
		}

		events, err := deps.store.QueryRadarEvents(r.Context(), filter)
		if err != nil {
			if deps.logger != nil {
				deps.logger.Error("query radar events failed", "err", err)
			}
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to query radar events"})
			return
		}
		if events == nil {
			events = []store.RadarEvent{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"count":  len(events),
			"events": events,
		})
	})

	mux.HandleFunc("GET /v1/radar/scorecard", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		runMode := strings.TrimSpace(q.Get("run_mode"))
		if runMode == "" {
			runMode = "live"
		}
		days := 30
		if rawDays := strings.TrimSpace(q.Get("days")); rawDays != "" {
			v, err := strconv.Atoi(rawDays)
			if err != nil || v <= 0 || v > 3650 {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid days parameter"})
				return
			}
			days = v
		}

		rows, err := deps.store.QueryScorecard(r.Context(), runMode, days)
		if err != nil {
			if deps.logger != nil {
				deps.logger.Error("query radar scorecard failed", "err", err)
			}
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to query radar scorecard"})
			return
		}
		if rows == nil {
			rows = []store.ScorecardRow{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"run_mode": runMode,
			"days":     days,
			"rows":     rows,
		})
	})

	mux.HandleFunc("GET /v1/radar/tracks", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"enable_radar_poll":       deps.cfg.Radar.EnablePoll,
			"enable_outcome_backfill": deps.cfg.Radar.EnableOutcomeBackfill,
			"poll_interval_sec":       deps.cfg.Radar.PollIntervalSec,
			"backfill_interval_sec":   deps.cfg.Radar.BackfillIntervalSec,
			"blocked_attr_labels":     radar.BlockedPushAttrLabels,
			"feishu_configured":       strings.TrimSpace(deps.cfg.Alert.FeishuWebhookURL) != "",
			"tracks":                  deps.cfg.Radar.TrackDescriptors(),
		})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	defaultCfgPath := strings.TrimSpace(os.Getenv("MEME_RADAR_CONFIG"))
	cfgPath := flag.String("config", defaultCfgPath, "optional path to YAML configuration file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("failed to load configuration", "path", *cfgPath, "err", err)
		os.Exit(1)
	}

	if strings.TrimSpace(cfg.Timescale.DSN) == "" {
		logger.Error("TIMESCALE_DSN is required (set TIMESCALE_DSN env var or timescale.dsn in YAML config)")
		os.Exit(1)
	}

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()

	pgStore, err := store.NewPGStore(rootCtx, cfg.Timescale.DSN, cfg.Timescale.MaxConns)
	if err != nil {
		logger.Error("failed to connect to TimescaleDB", "err", err)
		os.Exit(1)
	}
	defer pgStore.Close()

	var rdb *redis.Client
	if strings.TrimSpace(cfg.Redis.Addr) != "" {
		rdb = redis.NewClient(&redis.Options{
			Addr:         cfg.Redis.Addr,
			Password:     cfg.Redis.Password,
			DB:           cfg.Redis.DB,
			DialTimeout:  3 * time.Second,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
		})
		pingCtx, cancel := context.WithTimeout(rootCtx, 2*time.Second)
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			logger.Warn("redis ping failed at startup; continuing with in-memory cooldowns", "addr", cfg.Redis.Addr, "err", err)
		}
		cancel()
		defer func() {
			if err := rdb.Close(); err != nil {
				logger.Warn("redis close error", "err", err)
			}
		}()
	}

	algoClient := algoclient.NewClient(cfg.Algo.BaseURL, cfg.Algo.Timeout(), nil)
	okxClient := okx.NewClient(okx.Options{
		BaseURL:      cfg.OKX.BaseURL,
		BearerToken:  cfg.OKX.BearerToken,
		PriorityLane: cfg.OKX.PriorityLane,
		MaxPages:     cfg.OKX.MaxPages,
		PageLimit:    cfg.OKX.PageLimit,
		Timeout:      cfg.OKX.Timeout(),
	})
	feishuClient := notify.NewFeishuClient(
		cfg.Alert.FeishuWebhookURL,
		cfg.Alert.FeishuSecret,
		cfg.Alert.Timeout(),
		nil,
	)

	engine := radar.NewEngine(radar.Options{
		Config:   cfg,
		Store:    pgStore,
		Algo:     algoClient,
		OKX:      okxClient,
		Notifier: feishuClient,
		Redis:    rdb,
		Logger:   logger,
	})

	status := &runtimeStatus{}
	var wg sync.WaitGroup

	if cfg.Radar.EnablePoll {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runPollLoop(rootCtx, engine, cfg.Radar.PollInterval(), status, logger)
		}()
		logger.Info("radar poll loop enabled", "interval", cfg.Radar.PollInterval().String())
	} else {
		logger.Info("radar poll loop disabled (set ENABLE_RADAR_POLL=true to enable)")
	}

	if cfg.Radar.EnableOutcomeBackfill {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runBackfillLoop(rootCtx, pgStore, cfg.Radar.BackfillInterval(), status, logger)
		}()
		logger.Info("outcome backfill loop enabled", "interval", cfg.Radar.BackfillInterval().String())
	} else {
		logger.Info("outcome backfill loop disabled")
	}

	srv := &http.Server{
		Addr:         cfg.Server.ListenAddr,
		Handler:      newHTTPHandler(serverDeps{cfg: cfg, store: pgStore, redis: rdb, status: status, logger: logger}),
		ReadTimeout:  time.Duration(cfg.Server.ReadTimeoutSec) * time.Second,
		WriteTimeout: time.Duration(cfg.Server.WriteTimeoutSec) * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("meme-radar HTTP server listening",
			"addr", cfg.Server.ListenAddr,
			"algo_url", cfg.Algo.BaseURL,
			"okx_url", cfg.OKX.BaseURL,
			"feishu_enabled", feishuClient.Enabled(),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-rootCtx.Done():
		logger.Info("shutdown signal received; draining meme-radar")
	case err := <-errCh:
		if err != nil {
			logger.Error("HTTP server failed", "err", err)
			stopSignals()
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.Server.GracefulStopSec)*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server graceful shutdown error", "err", err)
	}

	wg.Wait()
	logger.Info("meme-radar stopped cleanly")
}

func runPollLoop(ctx context.Context, engine *radar.Engine, interval time.Duration, status *runtimeStatus, logger *slog.Logger) {
	runOnce := func() {
		tickCtx, cancel := context.WithTimeout(ctx, maxDuration(interval*2, 45*time.Second))
		defer cancel()
		stats, err := engine.RunTick(tickCtx)
		status.recordPoll(time.Now(), stats, err)
		if err != nil {
			logger.Warn("radar tick completed with errors",
				"scanned", stats.ScannedTokens,
				"triggered", stats.Triggered,
				"recorded", stats.Recorded,
				"pushed", stats.Pushed,
				"err", err,
			)
		} else {
			logger.Info("radar tick completed",
				"scanned", stats.ScannedTokens,
				"triggered", stats.Triggered,
				"suppressed", stats.Suppressed,
				"recorded", stats.Recorded,
				"pushed", stats.Pushed,
			)
		}
	}

	runOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

func runBackfillLoop(ctx context.Context, st *store.PGStore, interval time.Duration, status *runtimeStatus, logger *slog.Logger) {
	runOnce := func() {
		bfCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		now := time.Now().UTC()
		stats, err := st.BackfillDueOutcomes(bfCtx, now)
		status.recordBackfill(now, stats, err)
		if err != nil {
			logger.Warn("outcome backfill failed", "err", err)
			return
		}
		if stats.Checked4h > 0 || stats.Checked24h > 0 {
			logger.Info("outcome backfill completed",
				"checked_4h", stats.Checked4h,
				"updated_4h", stats.Updated4h,
				"checked_24h", stats.Checked24h,
				"updated_24h", stats.Updated24h,
			)
		}
	}

	runOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

// Compile-time check ensuring *store.PGStore satisfies both queryStore and radar.Store.
var (
	_ queryStore  = (*store.PGStore)(nil)
	_ radar.Store = (*store.PGStore)(nil)
)
