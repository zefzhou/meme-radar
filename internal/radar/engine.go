package radar

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/zefzhou/meme-radar/internal/algoclient"
	"github.com/zefzhou/meme-radar/internal/config"
	"github.com/zefzhou/meme-radar/internal/notify"
	"github.com/zefzhou/meme-radar/internal/okx"
	"github.com/zefzhou/meme-radar/internal/store"
)

const (
	drilldownWindow     = 4 * time.Hour
	redisOpTimeout      = 500 * time.Millisecond
	redisKnownOpSetKey  = "radar:known_op_wallets"
	redisCooldownPrefix = "radar:cd:"
)

// BlockedPushAttrLabels lists attribution labels that must never be pushed to Feishu,
// even when the event's track has push enabled.
var BlockedPushAttrLabels = []string{
	"wash_churn",
	"retail_fomo",
	"thin_inactive",
}

var blockedPushSet = map[string]struct{}{
	"wash_churn":    {},
	"retail_fomo":   {},
	"thin_inactive": {},
}

// Store abstracts TimescaleDB persistence required by the radar engine.
type Store interface {
	ListActiveTokenInputs(ctx context.Context, lookbackHours int, limit int) ([]store.ActiveTokenInput, error)
	InsertRadarEvent(ctx context.Context, ev store.RadarEvent) error
	MarkEventPushed(ctx context.Context, eventID string) error
}

// AlgoClient abstracts meme-algo RPCs used by the radar engine.
type AlgoClient interface {
	DetectBatch(ctx context.Context, req algoclient.DetectBatchRequest) (*algoclient.DetectBatchResponse, error)
	Drilldown(ctx context.Context, req algoclient.DrilldownRequest) (*algoclient.DrilldownResponse, error)
}

// OKXClient abstracts OKX token trade fetching used for 4h attribution drilldown.
type OKXClient interface {
	FetchTokenTrades(ctx context.Context, addr string, startMs, endMs int64, maxPages int) ([]okx.Trade, error)
}

// Notifier abstracts Feishu alert delivery.
type Notifier interface {
	Enabled() bool
	SendRadarAlert(ctx context.Context, alert notify.RadarAlert) error
}

// TickStats summarizes the outcome of a single radar detection tick.
type TickStats struct {
	ScannedTokens int
	Triggered     int
	Suppressed    int
	Recorded      int
	Pushed        int
	Errors        int
}

// Options configures a radar Engine.
type Options struct {
	Config   config.Config
	Store    Store
	Algo     AlgoClient
	OKX      OKXClient
	Notifier Notifier
	Redis    *redis.Client
	Logger   *slog.Logger
	Now      func() time.Time
}

// Engine orchestrates radar polling, cooldown/cap governance, OKX drilldown, persistence, and alerting.
type Engine struct {
	cfg      config.Config
	store    Store
	algo     AlgoClient
	okx      OKXClient
	notifier Notifier
	rdb      *redis.Client
	logger   *slog.Logger
	now      func() time.Time

	mu          sync.Mutex
	cooldowns   map[string]time.Time // key: track + ":" + token -> expiresAt
	track4Hits  []time.Time          // sliding window timestamps for Track 4 global cap
	lastPruneAt time.Time
}

// NewEngine creates a configured radar orchestrator Engine.
func NewEngine(opts Options) *Engine {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Engine{
		cfg:       opts.Config,
		store:     opts.Store,
		algo:      opts.Algo,
		okx:       opts.OKX,
		notifier:  opts.Notifier,
		rdb:       opts.Redis,
		logger:    logger,
		now:       nowFn,
		cooldowns: make(map[string]time.Time, 256),
	}
}

// ShouldPush returns true iff the track has push enabled and attrLabel is actionable (not blocked/error/empty).
func (e *Engine) ShouldPush(track, attrLabel string) bool {
	if !e.cfg.Radar.TrackPushEnabled(track) {
		return false
	}
	label := strings.ToLower(strings.TrimSpace(attrLabel))
	if label == "" || label == "pending" || strings.HasPrefix(label, "error_") {
		return false
	}
	_, blocked := blockedPushSet[label]
	return !blocked
}

// RunTick executes one full radar poll cycle:
// load active tokens -> DetectBatch -> filter cooldown & Track 4 cap -> OKX 4h trades -> Drilldown -> insert -> Feishu push.
func (e *Engine) RunTick(ctx context.Context) (TickStats, error) {
	var stats TickStats
	now := e.now().UTC()

	active, err := e.store.ListActiveTokenInputs(ctx, e.cfg.Radar.ActiveLookbackHours, e.cfg.Radar.ActiveTokenLimit)
	if err != nil {
		return stats, fmt.Errorf("radar: list active tokens: %w", err)
	}
	stats.ScannedTokens = len(active)
	if len(active) == 0 {
		return stats, nil
	}

	byToken := make(map[string]store.ActiveTokenInput, len(active))
	items := make([]algoclient.DetectBatchItem, 0, len(active))
	itemsByToken := make(map[string]algoclient.DetectBatchItem, len(active))

	nowMs := now.UnixMilli()
	for _, tok := range active {
		addr := strings.ToLower(strings.TrimSpace(tok.TokenAddress))
		if addr == "" {
			continue
		}
		tok.TokenAddress = addr
		byToken[addr] = tok

		item := buildDetectItem(tok, nowMs)
		items = append(items, item)
		itemsByToken[addr] = item
	}

	knownOpWallets := e.loadKnownOpWallets(ctx)

	batchSize := e.cfg.Radar.DetectBatchSize
	if batchSize <= 0 {
		batchSize = 100
	}

	var errs []error
	for start := 0; start < len(items); start += batchSize {
		if ctx.Err() != nil {
			return stats, ctx.Err()
		}
		end := start + batchSize
		if end > len(items) {
			end = len(items)
		}

		resp, err := e.algo.DetectBatch(ctx, algoclient.DetectBatchRequest{
			Items: items[start:end],
		})
		if err != nil {
			stats.Errors++
			errs = append(errs, fmt.Errorf("detect-batch [%d:%d]: %w", start, end, err))
			e.logger.Error("radar detect-batch failed", "start", start, "end", end, "err", err)
			continue
		}
		if resp == nil {
			continue
		}

		for _, res := range resp.Results {
			if !res.Triggered {
				continue
			}
			stats.Triggered++

			token := strings.ToLower(strings.TrimSpace(res.Token))
			track := config.NormalizeTrack(res.Track)
			if token == "" || track == "" {
				continue
			}

			allowed, reason := e.allowTrigger(ctx, token, track, now)
			if !allowed {
				stats.Suppressed++
				e.logger.Debug("radar trigger suppressed", "token", token, "track", track, "reason", reason)
				continue
			}

			tok, ok := byToken[token]
			if !ok {
				tok = store.ActiveTokenInput{TokenAddress: token}
			}
			detectItem := itemsByToken[token]

			ev, alert, handleErr := e.processTrigger(ctx, now, resp.AlgoVersion, tok, detectItem, res, track, knownOpWallets)
			if handleErr != nil {
				stats.Errors++
				errs = append(errs, handleErr)
			}

			if err := e.store.InsertRadarEvent(ctx, ev); err != nil {
				stats.Errors++
				errs = append(errs, fmt.Errorf("insert event %s: %w", ev.EventID, err))
				e.logger.Error("radar insert event failed", "event_id", ev.EventID, "err", err)
				continue
			}
			stats.Recorded++

			if e.ShouldPush(track, ev.AttrLabel) && e.notifier != nil && e.notifier.Enabled() {
				if err := e.notifier.SendRadarAlert(ctx, alert); err != nil {
					stats.Errors++
					errs = append(errs, fmt.Errorf("feishu push %s: %w", ev.EventID, err))
					e.logger.Error("radar feishu push failed", "event_id", ev.EventID, "token", token, "err", err)
				} else {
					if err := e.store.MarkEventPushed(ctx, ev.EventID); err != nil {
						stats.Errors++
						errs = append(errs, fmt.Errorf("mark pushed %s: %w", ev.EventID, err))
						e.logger.Error("radar mark pushed failed", "event_id", ev.EventID, "err", err)
					} else {
						stats.Pushed++
					}
				}
			}
		}
	}

	return stats, errors.Join(errs...)
}

func (e *Engine) processTrigger(
	ctx context.Context,
	now time.Time,
	detectAlgoVersion string,
	tok store.ActiveTokenInput,
	detectItem algoclient.DetectBatchItem,
	res algoclient.DetectBatchResult,
	track string,
	knownOpWallets []string,
) (store.RadarEvent, notify.RadarAlert, error) {
	eventID := fmt.Sprintf("live:%s:%s:%d", track, tok.TokenAddress, now.UnixMilli())

	riskTier := strings.TrimSpace(res.RiskTier)
	if riskTier == "" {
		riskTier = "medium"
	}
	riskFactors := res.RiskFactors
	if riskFactors == nil {
		riskFactors = []string{}
	}
	featuresL1 := res.FeaturesL1
	if featuresL1 == nil {
		featuresL1 = map[string]float64{}
	}

	var migAgeH float64
	if detectItem.MigratedAgeH != nil {
		migAgeH = *detectItem.MigratedAgeH
	}

	ev := store.RadarEvent{
		EventID:      eventID,
		RunMode:      "live",
		TokenAddress: tok.TokenAddress,
		Symbol:       tok.Symbol,
		Track:        track,
		TriggeredAt:  now,
		MCUSD:        tok.MCUSD,
		LPUSD:        tok.LPUSD,
		TokenAgeH:    detectItem.TokenAgeH,
		MigratedAgeH: migAgeH,
		AlgoVersion:  firstNonEmpty(detectAlgoVersion, "unknown"),
		AnomalyZ:     res.AnomalyZ,
		Risk4hScore:  res.Risk4hScore,
		Risk24hScore: res.Risk24hScore,
		RiskTier:     riskTier,
		RiskFactors:  riskFactors,
		FeaturesL1:   featuresL1,
		AttrLabel:    "pending",
		AttrDetail: map[string]any{
			"trigger_reason": res.TriggerReason,
		},
		Pushed:      false,
		PriceAtTrig: tok.PriceUSD,
	}

	alert := notify.RadarAlert{
		EventID:       ev.EventID,
		TokenAddress:  ev.TokenAddress,
		Symbol:        ev.Symbol,
		Track:         ev.Track,
		TriggeredAt:   ev.TriggeredAt,
		MCUSD:         ev.MCUSD,
		LPUSD:         ev.LPUSD,
		PriceAtTrig:   ev.PriceAtTrig,
		TokenAgeH:     ev.TokenAgeH,
		MigratedAgeH:  ev.MigratedAgeH,
		AnomalyZ:      ev.AnomalyZ,
		TriggerReason: res.TriggerReason,
		Risk4hScore:   ev.Risk4hScore,
		Risk24hScore:  ev.Risk24hScore,
		RiskTier:      ev.RiskTier,
		RiskFactors:   ev.RiskFactors,
	}

	startMs := now.Add(-drilldownWindow).UnixMilli()
	endMs := now.UnixMilli()
	trades, err := e.okx.FetchTokenTrades(ctx, tok.TokenAddress, startMs, endMs, e.cfg.OKX.MaxPages)
	if err != nil {
		ev.AttrLabel = "error_okx_fetch"
		ev.AttrDetail["okx_error"] = err.Error()
		alert.AttrLabel = ev.AttrLabel
		e.logger.Warn("radar okx trades fetch failed", "token", tok.TokenAddress, "track", track, "err", err)
		return ev, alert, fmt.Errorf("okx fetch %s: %w", tok.TokenAddress, err)
	}

	algoTrades := make([]algoclient.TradeItem, 0, len(trades))
	for _, tr := range trades {
		algoTrades = append(algoTrades, algoclient.TradeItem{
			TsMs:     tr.EventTimeMs,
			Wallet:   tr.Wallet,
			Side:     tr.Side,
			USD:      tr.ValueUSD,
			PriceUSD: tr.PriceUSD,
			MevFlag:  tr.MevFlag,
		})
	}

	dd, err := e.algo.Drilldown(ctx, algoclient.DrilldownRequest{
		Token:          tok.TokenAddress,
		MCUSD:          tok.MCUSD,
		LPUSD:          tok.LPUSD,
		Trades4h:       algoTrades,
		KnownOpWallets: knownOpWallets,
	})
	if err != nil {
		ev.AttrLabel = "error_drilldown"
		ev.AttrDetail["drilldown_error"] = err.Error()
		ev.AttrDetail["trades_fetched"] = len(trades)
		alert.AttrLabel = ev.AttrLabel
		e.logger.Warn("radar drilldown failed", "token", tok.TokenAddress, "track", track, "err", err)
		return ev, alert, fmt.Errorf("drilldown %s: %w", tok.TokenAddress, err)
	}

	if dd != nil {
		ev.AlgoVersion = firstNonEmpty(dd.AlgoVersion, detectAlgoVersion, "unknown")
		ev.AttrLabel = firstNonEmpty(strings.TrimSpace(dd.AttrLabel), "unknown")

		wash := dd.WashRatio4h
		top1Buy := dd.Top1Buy4h
		posMaj := dd.PosMajWallets
		atsDiv := dd.ATSDiv4h
		netFlow := dd.NetFlow4h
		largeNet := dd.LargeNet4h
		top1Sell := dd.Top1Sell4h
		negMaj := dd.NegMajWallets
		traders := dd.Traders4h
		vol4h := dd.Vol4h

		ev.WashRatio4h = &wash
		ev.Top1Buy4h = &top1Buy
		ev.PosMajWallets = &posMaj
		ev.ATSDiv4h = &atsDiv
		ev.KnownOpHit = dd.KnownOpHit
		ev.AttrDetail = map[string]any{
			"trigger_reason":  res.TriggerReason,
			"trades_fetched":  len(trades),
			"net_flow_4h":     dd.NetFlow4h,
			"large_net_4h":    dd.LargeNet4h,
			"top1_sell_4h":    dd.Top1Sell4h,
			"neg_maj_wallets": dd.NegMajWallets,
			"traders_4h":      dd.Traders4h,
			"vol_4h":          dd.Vol4h,
			"summary":         dd.Summary,
		}

		alert.AttrLabel = ev.AttrLabel
		alert.WashRatio4h = &wash
		alert.NetFlow4h = &netFlow
		alert.LargeNet4h = &largeNet
		alert.Top1Buy4h = &top1Buy
		alert.Top1Sell4h = &top1Sell
		alert.PosMajWallets = &posMaj
		alert.NegMajWallets = &negMaj
		alert.ATSDiv4h = &atsDiv
		alert.Traders4h = &traders
		alert.Vol4h = &vol4h
		alert.KnownOpHit = dd.KnownOpHit
		alert.Summary = dd.Summary
	}

	return ev, alert, nil
}

// allowTrigger checks per-token-per-track cooldown and Track 4 sliding 10m global cap.
// When permitted, it records the trigger in cooldown state and returns (true, "").
func (e *Engine) allowTrigger(ctx context.Context, token, track string, now time.Time) (bool, string) {
	cooldown := e.cfg.Radar.TrackCooldown(track)
	key := track + ":" + token

	e.mu.Lock()
	if e.lastPruneAt.IsZero() || now.Sub(e.lastPruneAt) >= 5*time.Minute {
		for k, exp := range e.cooldowns {
			if !now.Before(exp) {
				delete(e.cooldowns, k)
			}
		}
		e.lastPruneAt = now
	}

	if exp, exists := e.cooldowns[key]; exists && now.Before(exp) {
		e.mu.Unlock()
		return false, "cooldown"
	}

	if track == config.Track4FreshPVP {
		capCount, capWindow := e.cfg.Radar.Track4GlobalCap()
		cutoff := now.Add(-capWindow)
		kept := e.track4Hits[:0]
		for _, ts := range e.track4Hits {
			if ts.After(cutoff) {
				kept = append(kept, ts)
			}
		}
		e.track4Hits = kept
		if len(e.track4Hits) >= capCount {
			e.mu.Unlock()
			return false, "track4_global_cap"
		}
	}
	e.mu.Unlock()

	// Best-effort distributed cooldown check in Redis (if configured).
	if e.rdb != nil {
		rctx, cancel := context.WithTimeout(ctx, redisOpTimeout)
		ok, err := e.rdb.SetNX(rctx, redisCooldownPrefix+key, now.Unix(), cooldown).Result()
		cancel()
		if err == nil && !ok {
			e.mu.Lock()
			e.cooldowns[key] = now.Add(cooldown)
			e.mu.Unlock()
			return false, "redis_cooldown"
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if exp, exists := e.cooldowns[key]; exists && now.Before(exp) {
		return false, "cooldown"
	}
	if track == config.Track4FreshPVP {
		capCount, capWindow := e.cfg.Radar.Track4GlobalCap()
		cutoff := now.Add(-capWindow)
		kept := e.track4Hits[:0]
		for _, ts := range e.track4Hits {
			if ts.After(cutoff) {
				kept = append(kept, ts)
			}
		}
		e.track4Hits = kept
		if len(e.track4Hits) >= capCount {
			return false, "track4_global_cap"
		}
		e.track4Hits = append(e.track4Hits, now)
	}
	e.cooldowns[key] = now.Add(cooldown)
	return true, ""
}

func (e *Engine) loadKnownOpWallets(ctx context.Context) []string {
	seen := make(map[string]struct{}, len(e.cfg.Radar.KnownOpWallets))
	out := make([]string, 0, len(e.cfg.Radar.KnownOpWallets))
	add := func(w string) {
		norm := strings.ToLower(strings.TrimSpace(w))
		if norm == "" {
			return
		}
		if _, exists := seen[norm]; !exists {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}
	for _, w := range e.cfg.Radar.KnownOpWallets {
		add(w)
	}
	if e.rdb != nil {
		rctx, cancel := context.WithTimeout(ctx, redisOpTimeout)
		members, err := e.rdb.SMembers(rctx, redisKnownOpSetKey).Result()
		cancel()
		if err == nil {
			for _, m := range members {
				add(m)
			}
		}
	}
	return out
}

func buildDetectItem(tok store.ActiveTokenInput, nowMs int64) algoclient.DetectBatchItem {
	var tokenAgeH float64
	if tok.CreatedAtMs > 0 && nowMs > tok.CreatedAtMs {
		tokenAgeH = float64(nowMs-tok.CreatedAtMs) / 3_600_000.0
	}
	var migratedAgeH *float64
	if tok.MigratedAtMs > 0 && nowMs >= tok.MigratedAtMs {
		v := float64(nowMs-tok.MigratedAtMs) / 3_600_000.0
		migratedAgeH = &v
	}

	bars := make([]algoclient.Bar1h, 0, len(tok.Bars1h))
	for _, b := range tok.Bars1h {
		tsMs := b.TsMs
		if tsMs == 0 && !b.BucketTs.IsZero() {
			tsMs = b.BucketTs.UTC().UnixMilli()
		}
		bars = append(bars, algoclient.Bar1h{
			TsMs:    tsMs,
			Open:    b.Open,
			High:    b.High,
			Low:     b.Low,
			Close:   b.Close,
			VolUSD:  b.VolUSD,
			BaseVol: b.BaseVol,
		})
	}

	return algoclient.DetectBatchItem{
		Token:        tok.TokenAddress,
		Symbol:       tok.Symbol,
		Stage:        tok.Stage,
		Progress:     tok.Progress,
		MCUSD:        tok.MCUSD,
		LPUSD:        tok.LPUSD,
		TokenAgeH:    tokenAgeH,
		MigratedAgeH: migratedAgeH,
		Vol5m:        tok.Vol5m,
		Vol1h:        tok.Vol1h,
		Bars1h:       bars,
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
