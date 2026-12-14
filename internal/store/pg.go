package store

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultLookbackHours = 1
	defaultActiveLimit   = 500
	defaultQueryLimit    = 50
	maxQueryLimit        = 500
	defaultScorecardDays = 30
	maxBackfillBatch     = 200
)

// Bar1h represents a 1-hour OHLCV bar loaded from token_bars_1h.
type Bar1h struct {
	BucketTs time.Time `json:"bucket_ts"`
	TsMs     int64     `json:"ts_ms"`
	Open     float64   `json:"open"`
	High     float64   `json:"high"`
	Low      float64   `json:"low"`
	Close    float64   `json:"close"`
	VolUSD   float64   `json:"vol_usd"`
	BaseVol  float64   `json:"base_vol"`
	LPUSD    *float64  `json:"lp_usd,omitempty"`
	MCUSD    *float64  `json:"mc_usd,omitempty"`
}

// PriceBar is a minimal OHLC bar used for forward outcome calculation.
type PriceBar struct {
	BucketTs time.Time
	Open     float64
	High     float64
	Low      float64
	Close    float64
}

// ActiveTokenInput bundles metadata, recent 1h bars, and short-horizon volume/price stats for detection.
type ActiveTokenInput struct {
	TokenAddress string
	Symbol       string
	Stage        string
	Progress     float64
	TotalSupply  float64
	CreatedAtMs  int64
	MigratedAtMs int64
	PriceUSD     float64
	MCUSD        float64
	LPUSD        *float64
	Vol5m        float64
	Vol1h        float64
	Bars1h       []Bar1h
}

// RadarEvent maps directly to a row in TimescaleDB table radar_events.
type RadarEvent struct {
	EventID       string             `json:"event_id"`
	RunMode       string             `json:"run_mode"`
	TokenAddress  string             `json:"token_address"`
	Symbol        string             `json:"symbol"`
	Track         string             `json:"track"`
	TriggeredAt   time.Time          `json:"triggered_at"`
	MCUSD         float64            `json:"mc_usd"`
	LPUSD         *float64           `json:"lp_usd"`
	TokenAgeH     float64            `json:"token_age_h"`
	MigratedAgeH  float64            `json:"migrated_age_h"`
	AlgoVersion   string             `json:"algo_version"`
	AnomalyZ      float64            `json:"anomaly_z"`
	Risk4hScore   *float64           `json:"risk_4h_score"`
	Risk24hScore  *float64           `json:"risk_24h_score"`
	RiskTier      string             `json:"risk_tier"`
	RiskFactors   []string           `json:"risk_factors"`
	FeaturesL1    map[string]float64 `json:"features_l1"`
	AttrLabel     string             `json:"attr_label"`
	WashRatio4h   *float64           `json:"wash_ratio_4h"`
	Top1Buy4h     *float64           `json:"top1_buy_4h"`
	PosMajWallets *int               `json:"pos_maj_wallets"`
	ATSDiv4h      *float64           `json:"ats_div_4h"`
	KnownOpHit    bool               `json:"known_op_hit"`
	AttrDetail    map[string]any     `json:"attr_detail"`
	Pushed        bool               `json:"pushed"`
	PriceAtTrig   float64            `json:"price_at_trig"`
	Ret4h         *float64           `json:"ret_4h"`
	MFE4h         *float64           `json:"mfe_4h"`
	MDD4h         *float64           `json:"mdd_4h"`
	Ret24h        *float64           `json:"ret_24h"`
	MFE24h        *float64           `json:"mfe_24h"`
	MDD24h        *float64           `json:"mdd_24h"`
	Backfilled4h  *time.Time         `json:"backfilled_4h"`
	Backfilled24h *time.Time         `json:"backfilled_24h"`
}

// EventFilter filters GET /v1/radar/events queries.
type EventFilter struct {
	RunMode   string
	Track     string
	AttrLabel string
	Token     string
	FromMs    int64
	Limit     int
}

// ScorecardRow summarizes forward-verified outcomes grouped by (track, attr_label).
type ScorecardRow struct {
	Track              string   `json:"track"`
	AttrLabel          string   `json:"attr_label"`
	Count              int      `json:"count"`
	Backfilled4hCount  int      `json:"backfilled_4h_count"`
	Backfilled24hCount int      `json:"backfilled_24h_count"`
	MedRet4h           *float64 `json:"med_ret_4h"`
	MedRet24h          *float64 `json:"med_ret_24h"`
	MeanRet24h         *float64 `json:"mean_ret_24h"`
	WinRate24h         *float64 `json:"win_rate_24h"`
	Pump30Rate24h      *float64 `json:"pump30_rate_24h"`
	Crash30Rate24h     *float64 `json:"crash30_rate_24h"`
}

// OutcomeMetrics holds forward return, MFE, and MDD relative to trigger price.
type OutcomeMetrics struct {
	Ret float64
	MFE float64
	MDD float64
}

// BackfillStats reports how many due events were checked and updated in one pass.
type BackfillStats struct {
	Checked4h  int
	Updated4h  int
	Checked24h int
	Updated24h int
}

// PGStore provides TimescaleDB persistence and queries for meme-radar.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore initializes a pgxpool connection pool and validates connectivity.
func NewPGStore(ctx context.Context, dsn string, maxConns int32) (*PGStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("store: TIMESCALE_DSN is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("store: parse TIMESCALE_DSN: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: connect pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping timescale: %w", err)
	}
	return &PGStore{pool: pool}, nil
}

// Close shuts down the pgx connection pool.
func (s *PGStore) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

// Ping verifies TimescaleDB reachability.
func (s *PGStore) Ping(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("store: nil pool")
	}
	return s.pool.Ping(ctx)
}

// ListActiveTokenInputs loads tokens with bars in the last lookbackHours (default 1h),
// joined with token_meta, up to 48 recent 1h bars, and recent 1m volume/price/LP stats.
func (s *PGStore) ListActiveTokenInputs(ctx context.Context, lookbackHours int, limit int) ([]ActiveTokenInput, error) {
	if lookbackHours <= 0 {
		lookbackHours = defaultLookbackHours
	}
	if limit <= 0 {
		limit = defaultActiveLimit
	}

	const qActive = `
WITH recent AS (
	SELECT token_address, SUM(vol_usd) AS vol_recent
	FROM token_bars_1h
	WHERE bucket_ts >= NOW() - make_interval(hours => $1)
	GROUP BY token_address
	UNION ALL
	SELECT token_address, SUM(vol_usd) AS vol_recent
	FROM token_bars_1m
	WHERE bucket_ts >= NOW() - make_interval(hours => $1)
	GROUP BY token_address
)
SELECT token_address
FROM recent
GROUP BY token_address
ORDER BY MAX(vol_recent) DESC
LIMIT $2;`

	rows, err := s.pool.Query(ctx, qActive, lookbackHours, limit)
	if err != nil {
		return nil, fmt.Errorf("store: list active tokens: %w", err)
	}
	defer rows.Close()

	tokens := make([]string, 0, 64)
	for rows.Next() {
		var addr string
		if err := rows.Scan(&addr); err != nil {
			return nil, fmt.Errorf("store: scan active token: %w", err)
		}
		if addr != "" {
			tokens = append(tokens, addr)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate active tokens: %w", err)
	}
	if len(tokens) == 0 {
		return []ActiveTokenInput{}, nil
	}

	type metaRow struct {
		symbol       string
		stage        string
		totalSupply  float64
		createdAtMs  int64
		migratedAtMs int64
	}
	metas := make(map[string]metaRow, len(tokens))
	{
		const qMeta = `
SELECT token_address, symbol, stage, total_supply, created_at_ms, migrated_at_ms
FROM token_meta
WHERE token_address = ANY($1);`
		mRows, err := s.pool.Query(ctx, qMeta, tokens)
		if err != nil {
			return nil, fmt.Errorf("store: fetch token_meta: %w", err)
		}
		defer mRows.Close()
		for mRows.Next() {
			var addr string
			var m metaRow
			if err := mRows.Scan(&addr, &m.symbol, &m.stage, &m.totalSupply, &m.createdAtMs, &m.migratedAtMs); err != nil {
				return nil, fmt.Errorf("store: scan token_meta: %w", err)
			}
			metas[addr] = m
		}
		if err := mRows.Err(); err != nil {
			return nil, fmt.Errorf("store: iterate token_meta: %w", err)
		}
	}

	barsByTok := make(map[string][]Bar1h, len(tokens))
	{
		const qBars = `
WITH ranked AS (
	SELECT token_address, bucket_ts, open, high, low, close, vol_usd,
	       COALESCE(base_vol, 0) AS base_vol, lp_usd, mc_usd,
	       ROW_NUMBER() OVER (PARTITION BY token_address ORDER BY bucket_ts DESC) AS rn
	FROM token_bars_1h
	WHERE token_address = ANY($1)
	  AND bucket_ts >= NOW() - INTERVAL '90 days'
)
SELECT token_address, bucket_ts, open, high, low, close, vol_usd, base_vol, lp_usd, mc_usd
FROM ranked
WHERE rn <= 48
ORDER BY token_address ASC, bucket_ts ASC;`
		bRows, err := s.pool.Query(ctx, qBars, tokens)
		if err != nil {
			return nil, fmt.Errorf("store: fetch token_bars_1h: %w", err)
		}
		defer bRows.Close()
		for bRows.Next() {
			var addr string
			var b Bar1h
			if err := bRows.Scan(
				&addr, &b.BucketTs, &b.Open, &b.High, &b.Low, &b.Close,
				&b.VolUSD, &b.BaseVol, &b.LPUSD, &b.MCUSD,
			); err != nil {
				return nil, fmt.Errorf("store: scan token_bars_1h: %w", err)
			}
			b.TsMs = b.BucketTs.UTC().UnixMilli()
			barsByTok[addr] = append(barsByTok[addr], b)
		}
		if err := bRows.Err(); err != nil {
			return nil, fmt.Errorf("store: iterate token_bars_1h: %w", err)
		}
	}

	type shortStats struct {
		vol5m       float64
		vol1h       float64
		latestClose *float64
		latestLP    *float64
		latestMC    *float64
	}
	stats1m := make(map[string]shortStats, len(tokens))
	{
		const q1m = `
SELECT token_address,
       COALESCE(SUM(vol_usd) FILTER (WHERE bucket_ts >= NOW() - INTERVAL '5 minutes'), 0) AS vol_5m,
       COALESCE(SUM(vol_usd), 0) AS vol_1h,
       (ARRAY_AGG(close ORDER BY bucket_ts DESC))[1] AS latest_close,
       (ARRAY_AGG(lp_usd ORDER BY bucket_ts DESC) FILTER (WHERE lp_usd IS NOT NULL))[1] AS latest_lp,
       (ARRAY_AGG(mc_usd ORDER BY bucket_ts DESC) FILTER (WHERE mc_usd IS NOT NULL))[1] AS latest_mc
FROM token_bars_1m
WHERE token_address = ANY($1)
  AND bucket_ts >= NOW() - INTERVAL '1 hour'
GROUP BY token_address;`
		sRows, err := s.pool.Query(ctx, q1m, tokens)
		if err != nil {
			return nil, fmt.Errorf("store: fetch token_bars_1m stats: %w", err)
		}
		defer sRows.Close()
		for sRows.Next() {
			var addr string
			var st shortStats
			if err := sRows.Scan(&addr, &st.vol5m, &st.vol1h, &st.latestClose, &st.latestLP, &st.latestMC); err != nil {
				return nil, fmt.Errorf("store: scan token_bars_1m stats: %w", err)
			}
			stats1m[addr] = st
		}
		if err := sRows.Err(); err != nil {
			return nil, fmt.Errorf("store: iterate token_bars_1m stats: %w", err)
		}
	}

	out := make([]ActiveTokenInput, 0, len(tokens))
	for _, addr := range tokens {
		meta := metas[addr]
		bars := barsByTok[addr]
		st1m, has1m := stats1m[addr]

		stage := meta.stage
		if stage == "" {
			stage = "outer"
		}

		var priceUSD float64
		var mcUSD float64
		var lpUSD *float64
		var vol5m float64
		var vol1h float64

		if len(bars) > 0 {
			last := bars[len(bars)-1]
			priceUSD = last.Close
			vol1h = last.VolUSD
			if last.MCUSD != nil && *last.MCUSD > 0 {
				mcUSD = *last.MCUSD
			}
			for i := len(bars) - 1; i >= 0; i-- {
				if bars[i].LPUSD != nil {
					v := *bars[i].LPUSD
					lpUSD = &v
					break
				}
			}
		}

		if has1m {
			vol5m = st1m.vol5m
			if st1m.vol1h > vol1h {
				vol1h = st1m.vol1h
			}
			if st1m.latestClose != nil && *st1m.latestClose > 0 {
				priceUSD = *st1m.latestClose
			}
			if st1m.latestLP != nil {
				v := *st1m.latestLP
				lpUSD = &v
			}
			if st1m.latestMC != nil && *st1m.latestMC > 0 {
				mcUSD = *st1m.latestMC
			}
		}

		if mcUSD <= 0 && priceUSD > 0 && meta.totalSupply > 0 {
			mcUSD = priceUSD * meta.totalSupply
		}

		out = append(out, ActiveTokenInput{
			TokenAddress: addr,
			Symbol:       meta.symbol,
			Stage:        stage,
			TotalSupply:  meta.totalSupply,
			CreatedAtMs:  meta.createdAtMs,
			MigratedAtMs: meta.migratedAtMs,
			PriceUSD:     priceUSD,
			MCUSD:        mcUSD,
			LPUSD:        lpUSD,
			Vol5m:        vol5m,
			Vol1h:        vol1h,
			Bars1h:       bars,
		})
	}
	return out, nil
}

// InsertRadarEvent inserts a radar event idempotently (ON CONFLICT (event_id) DO NOTHING).
func (s *PGStore) InsertRadarEvent(ctx context.Context, ev RadarEvent) error {
	if strings.TrimSpace(ev.EventID) == "" {
		return fmt.Errorf("store: event_id is required")
	}
	if ev.RunMode == "" {
		ev.RunMode = "live"
	}
	if ev.RiskTier == "" {
		ev.RiskTier = "medium"
	}
	if ev.AttrLabel == "" {
		ev.AttrLabel = "pending"
	}
	if ev.TriggeredAt.IsZero() {
		ev.TriggeredAt = time.Now().UTC()
	}

	riskFactors := ev.RiskFactors
	if riskFactors == nil {
		riskFactors = []string{}
	}
	rfJSON, err := json.Marshal(riskFactors)
	if err != nil {
		return fmt.Errorf("store: marshal risk_factors: %w", err)
	}

	features := ev.FeaturesL1
	if features == nil {
		features = map[string]float64{}
	}
	flJSON, err := json.Marshal(features)
	if err != nil {
		return fmt.Errorf("store: marshal features_l1: %w", err)
	}

	attrDetail := ev.AttrDetail
	if attrDetail == nil {
		attrDetail = map[string]any{}
	}
	adJSON, err := json.Marshal(attrDetail)
	if err != nil {
		return fmt.Errorf("store: marshal attr_detail: %w", err)
	}

	const q = `
INSERT INTO radar_events (
	event_id, run_mode, token_address, symbol, track, triggered_at,
	mc_usd, lp_usd, token_age_h, migrated_age_h, algo_version, anomaly_z,
	risk_4h_score, risk_24h_score, risk_tier, risk_factors, features_l1,
	attr_label, wash_ratio_4h, top1_buy_4h, pos_maj_wallets, ats_div_4h,
	known_op_hit, attr_detail, pushed, price_at_trig
) VALUES (
	$1, $2, $3, $4, $5, $6,
	$7, $8, $9, $10, $11, $12,
	$13, $14, $15, $16::jsonb, $17::jsonb,
	$18, $19, $20, $21, $22,
	$23, $24::jsonb, $25, $26
) ON CONFLICT (event_id) DO NOTHING;`

	_, err = s.pool.Exec(ctx, q,
		ev.EventID,
		ev.RunMode,
		strings.ToLower(strings.TrimSpace(ev.TokenAddress)),
		ev.Symbol,
		ev.Track,
		ev.TriggeredAt.UTC(),
		ev.MCUSD,
		ev.LPUSD,
		ev.TokenAgeH,
		ev.MigratedAgeH,
		ev.AlgoVersion,
		ev.AnomalyZ,
		ev.Risk4hScore,
		ev.Risk24hScore,
		ev.RiskTier,
		string(rfJSON),
		string(flJSON),
		ev.AttrLabel,
		ev.WashRatio4h,
		ev.Top1Buy4h,
		ev.PosMajWallets,
		ev.ATSDiv4h,
		ev.KnownOpHit,
		string(adJSON),
		ev.Pushed,
		ev.PriceAtTrig,
	)
	if err != nil {
		return fmt.Errorf("store: insert radar_event %s: %w", ev.EventID, err)
	}
	return nil
}

// MarkEventPushed marks an already-persisted radar event as pushed=true after alert delivery.
func (s *PGStore) MarkEventPushed(ctx context.Context, eventID string) error {
	_, err := s.pool.Exec(ctx, `UPDATE radar_events SET pushed = TRUE WHERE event_id = $1;`, eventID)
	if err != nil {
		return fmt.Errorf("store: mark pushed %s: %w", eventID, err)
	}
	return nil
}

// QueryRadarEvents retrieves radar events matching filter, newest first.
func (s *PGStore) QueryRadarEvents(ctx context.Context, filter EventFilter) ([]RadarEvent, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultQueryLimit
	}
	if limit > maxQueryLimit {
		limit = maxQueryLimit
	}

	conds := make([]string, 0, 5)
	args := make([]any, 0, 6)
	addCond := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, len(args)))
	}

	runMode := strings.TrimSpace(filter.RunMode)
	if runMode == "" {
		runMode = "live"
	}
	if !strings.EqualFold(runMode, "all") {
		addCond("run_mode = $%d", runMode)
	}
	if tr := strings.TrimSpace(filter.Track); tr != "" {
		addCond("track = $%d", tr)
	}
	if attr := strings.TrimSpace(filter.AttrLabel); attr != "" {
		addCond("attr_label = $%d", attr)
	}
	if tok := strings.ToLower(strings.TrimSpace(filter.Token)); tok != "" {
		addCond("LOWER(token_address) = $%d", tok)
	}
	if filter.FromMs > 0 {
		addCond("triggered_at >= $%d", time.UnixMilli(filter.FromMs).UTC())
	}

	whereClause := ""
	if len(conds) > 0 {
		whereClause = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, limit)
	q := fmt.Sprintf(`
SELECT event_id, run_mode, token_address, symbol, track, triggered_at,
       mc_usd, lp_usd, token_age_h, migrated_age_h, algo_version, anomaly_z,
       risk_4h_score, risk_24h_score, risk_tier, risk_factors, features_l1,
       attr_label, wash_ratio_4h, top1_buy_4h, pos_maj_wallets, ats_div_4h,
       known_op_hit, attr_detail, pushed, price_at_trig,
       ret_4h, mfe_4h, mdd_4h, ret_24h, mfe_24h, mdd_24h,
       backfilled_4h, backfilled_24h
FROM radar_events
%s
ORDER BY triggered_at DESC
LIMIT $%d;`, whereClause, len(args))

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query radar_events: %w", err)
	}
	defer rows.Close()

	out := make([]RadarEvent, 0, min(limit, 64))
	for rows.Next() {
		var e RadarEvent
		var rfRaw, flRaw, adRaw []byte
		if err := rows.Scan(
			&e.EventID, &e.RunMode, &e.TokenAddress, &e.Symbol, &e.Track, &e.TriggeredAt,
			&e.MCUSD, &e.LPUSD, &e.TokenAgeH, &e.MigratedAgeH, &e.AlgoVersion, &e.AnomalyZ,
			&e.Risk4hScore, &e.Risk24hScore, &e.RiskTier, &rfRaw, &flRaw,
			&e.AttrLabel, &e.WashRatio4h, &e.Top1Buy4h, &e.PosMajWallets, &e.ATSDiv4h,
			&e.KnownOpHit, &adRaw, &e.Pushed, &e.PriceAtTrig,
			&e.Ret4h, &e.MFE4h, &e.MDD4h, &e.Ret24h, &e.MFE24h, &e.MDD24h,
			&e.Backfilled4h, &e.Backfilled24h,
		); err != nil {
			return nil, fmt.Errorf("store: scan radar_event: %w", err)
		}
		if len(rfRaw) > 0 {
			_ = json.Unmarshal(rfRaw, &e.RiskFactors)
		}
		if e.RiskFactors == nil {
			e.RiskFactors = []string{}
		}
		if len(flRaw) > 0 {
			_ = json.Unmarshal(flRaw, &e.FeaturesL1)
		}
		if e.FeaturesL1 == nil {
			e.FeaturesL1 = map[string]float64{}
		}
		if len(adRaw) > 0 {
			_ = json.Unmarshal(adRaw, &e.AttrDetail)
		}
		if e.AttrDetail == nil {
			e.AttrDetail = map[string]any{}
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate radar_events: %w", err)
	}
	return out, nil
}

// QueryScorecard aggregates radar_events grouped by (track, attr_label).
func (s *PGStore) QueryScorecard(ctx context.Context, runMode string, days int) ([]ScorecardRow, error) {
	if days <= 0 {
		days = defaultScorecardDays
	}
	runMode = strings.TrimSpace(runMode)
	if runMode == "" {
		runMode = "live"
	}

	var (
		rows pgx.Rows
		err  error
	)
	if strings.EqualFold(runMode, "all") {
		const qAll = `
SELECT track, attr_label,
       COUNT(*) AS cnt,
       COUNT(*) FILTER (WHERE backfilled_4h IS NOT NULL) AS bf4_cnt,
       COUNT(*) FILTER (WHERE backfilled_24h IS NOT NULL) AS bf24_cnt,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY ret_4h) FILTER (WHERE ret_4h IS NOT NULL) AS med_ret_4h,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY ret_24h) FILTER (WHERE ret_24h IS NOT NULL) AS med_ret_24h,
       AVG(ret_24h) FILTER (WHERE ret_24h IS NOT NULL) AS mean_ret_24h,
       AVG(CASE WHEN ret_24h > 0 THEN 1.0 ELSE 0.0 END) FILTER (WHERE ret_24h IS NOT NULL) AS win_rate_24h,
       AVG(CASE WHEN mfe_24h >= 0.30 THEN 1.0 ELSE 0.0 END) FILTER (WHERE mfe_24h IS NOT NULL) AS pump30_rate_24h,
       AVG(CASE WHEN mdd_24h <= -0.30 THEN 1.0 ELSE 0.0 END) FILTER (WHERE mdd_24h IS NOT NULL) AS crash30_rate_24h
FROM radar_events
WHERE triggered_at >= NOW() - make_interval(days => $1)
GROUP BY track, attr_label
ORDER BY track ASC, cnt DESC;`
		rows, err = s.pool.Query(ctx, qAll, days)
	} else {
		const qMode = `
SELECT track, attr_label,
       COUNT(*) AS cnt,
       COUNT(*) FILTER (WHERE backfilled_4h IS NOT NULL) AS bf4_cnt,
       COUNT(*) FILTER (WHERE backfilled_24h IS NOT NULL) AS bf24_cnt,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY ret_4h) FILTER (WHERE ret_4h IS NOT NULL) AS med_ret_4h,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY ret_24h) FILTER (WHERE ret_24h IS NOT NULL) AS med_ret_24h,
       AVG(ret_24h) FILTER (WHERE ret_24h IS NOT NULL) AS mean_ret_24h,
       AVG(CASE WHEN ret_24h > 0 THEN 1.0 ELSE 0.0 END) FILTER (WHERE ret_24h IS NOT NULL) AS win_rate_24h,
       AVG(CASE WHEN mfe_24h >= 0.30 THEN 1.0 ELSE 0.0 END) FILTER (WHERE mfe_24h IS NOT NULL) AS pump30_rate_24h,
       AVG(CASE WHEN mdd_24h <= -0.30 THEN 1.0 ELSE 0.0 END) FILTER (WHERE mdd_24h IS NOT NULL) AS crash30_rate_24h
FROM radar_events
WHERE run_mode = $1 AND triggered_at >= NOW() - make_interval(days => $2)
GROUP BY track, attr_label
ORDER BY track ASC, cnt DESC;`
		rows, err = s.pool.Query(ctx, qMode, runMode, days)
	}
	if err != nil {
		return nil, fmt.Errorf("store: query scorecard: %w", err)
	}
	defer rows.Close()

	out := make([]ScorecardRow, 0, 16)
	for rows.Next() {
		var r ScorecardRow
		if err := rows.Scan(
			&r.Track, &r.AttrLabel, &r.Count, &r.Backfilled4hCount, &r.Backfilled24hCount,
			&r.MedRet4h, &r.MedRet24h, &r.MeanRet24h, &r.WinRate24h, &r.Pump30Rate24h, &r.Crash30Rate24h,
		); err != nil {
			return nil, fmt.Errorf("store: scan scorecard row: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate scorecard rows: %w", err)
	}
	return out, nil
}

type dueEvent struct {
	eventID      string
	tokenAddress string
	triggeredAt  time.Time
	priceAtTrig  float64
}

// BackfillDueOutcomes computes exact +4h and +24h forward ret/mfe/mdd from local token_bars_1m
// and token_bars_1h for all due radar_events and updates them in place.
func (s *PGStore) BackfillDueOutcomes(ctx context.Context, now time.Time) (BackfillStats, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()

	var stats BackfillStats

	checked4, updated4, err := s.backfillHorizon(ctx, now, 4*time.Hour, true)
	if err != nil {
		return stats, err
	}
	stats.Checked4h = checked4
	stats.Updated4h = updated4

	checked24, updated24, err := s.backfillHorizon(ctx, now, 24*time.Hour, false)
	if err != nil {
		return stats, err
	}
	stats.Checked24h = checked24
	stats.Updated24h = updated24

	return stats, nil
}

func (s *PGStore) backfillHorizon(ctx context.Context, now time.Time, horizon time.Duration, is4h bool) (checked int, updated int, err error) {
	cutoff := now.Add(-horizon)

	var selectQ, updateQ string
	if is4h {
		selectQ = `
SELECT event_id, token_address, triggered_at, price_at_trig
FROM radar_events
WHERE backfilled_4h IS NULL AND triggered_at <= $1
ORDER BY triggered_at ASC
LIMIT $2;`
		updateQ = `
UPDATE radar_events
SET ret_4h = $2, mfe_4h = $3, mdd_4h = $4, backfilled_4h = $5
WHERE event_id = $1 AND backfilled_4h IS NULL;`
	} else {
		selectQ = `
SELECT event_id, token_address, triggered_at, price_at_trig
FROM radar_events
WHERE backfilled_24h IS NULL AND triggered_at <= $1
ORDER BY triggered_at ASC
LIMIT $2;`
		updateQ = `
UPDATE radar_events
SET ret_24h = $2, mfe_24h = $3, mdd_24h = $4, backfilled_24h = $5
WHERE event_id = $1 AND backfilled_24h IS NULL;`
	}

	rows, err := s.pool.Query(ctx, selectQ, cutoff, maxBackfillBatch)
	if err != nil {
		return 0, 0, fmt.Errorf("store: query due %s events: %w", horizon, err)
	}
	due := make([]dueEvent, 0, 32)
	for rows.Next() {
		var d dueEvent
		if err := rows.Scan(&d.eventID, &d.tokenAddress, &d.triggeredAt, &d.priceAtTrig); err != nil {
			rows.Close()
			return 0, 0, fmt.Errorf("store: scan due event: %w", err)
		}
		due = append(due, d)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, 0, fmt.Errorf("store: iterate due events: %w", err)
	}
	rows.Close()

	checked = len(due)
	for _, d := range due {
		if d.priceAtTrig <= 0 {
			continue
		}
		endTs := d.triggeredAt.UTC().Add(horizon)

		bars1m, err := s.fetchPriceBars(ctx, "token_bars_1m", d.tokenAddress, d.triggeredAt.UTC(), endTs)
		if err != nil {
			return checked, updated, fmt.Errorf("store: fetch 1m bars for %s: %w", d.eventID, err)
		}
		bars1h, err := s.fetchPriceBars(ctx, "token_bars_1h", d.tokenAddress, d.triggeredAt.UTC(), endTs)
		if err != nil {
			return checked, updated, fmt.Errorf("store: fetch 1h bars for %s: %w", d.eventID, err)
		}

		metrics, ok := ComputeWindowOutcome(d.priceAtTrig, bars1m, bars1h)
		if !ok {
			continue
		}

		tag, err := s.pool.Exec(ctx, updateQ, d.eventID, metrics.Ret, metrics.MFE, metrics.MDD, now)
		if err != nil {
			return checked, updated, fmt.Errorf("store: update %s outcome for %s: %w", horizon, d.eventID, err)
		}
		if tag.RowsAffected() > 0 {
			updated++
		}
	}
	return checked, updated, nil
}

func (s *PGStore) fetchPriceBars(ctx context.Context, table, token string, startExclusive, endInclusive time.Time) ([]PriceBar, error) {
	var q string
	switch table {
	case "token_bars_1m":
		q = `
SELECT bucket_ts, open, high, low, close
FROM token_bars_1m
WHERE token_address = $1 AND bucket_ts > $2 AND bucket_ts <= $3
ORDER BY bucket_ts ASC;`
	case "token_bars_1h":
		q = `
SELECT bucket_ts, open, high, low, close
FROM token_bars_1h
WHERE token_address = $1 AND bucket_ts > $2 AND bucket_ts <= $3
ORDER BY bucket_ts ASC;`
	default:
		return nil, fmt.Errorf("store: unsupported bar table %q", table)
	}

	rows, err := s.pool.Query(ctx, q, token, startExclusive, endInclusive)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]PriceBar, 0, 64)
	for rows.Next() {
		var b PriceBar
		if err := rows.Scan(&b.BucketTs, &b.Open, &b.High, &b.Low, &b.Close); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// ComputeWindowOutcome calculates unbiased forward return, MFE (>=0), and MDD (<=0) from forward bars.
// For any hour covered by 1m bars, 1m bars are preferred for higher granularity; uncovered hours fall back to 1h bars.
func ComputeWindowOutcome(priceAtTrig float64, bars1m []PriceBar, bars1h []PriceBar) (OutcomeMetrics, bool) {
	if priceAtTrig <= 0 || math.IsNaN(priceAtTrig) || math.IsInf(priceAtTrig, 0) {
		return OutcomeMetrics{}, false
	}

	hoursWith1m := make(map[int64]struct{}, len(bars1m)/10+1)
	selected := make([]PriceBar, 0, len(bars1m)+len(bars1h))

	for _, b := range bars1m {
		if b.Close <= 0 || math.IsNaN(b.Close) {
			continue
		}
		selected = append(selected, b)
		hourKey := b.BucketTs.UTC().Truncate(time.Hour).Unix()
		hoursWith1m[hourKey] = struct{}{}
	}

	for _, b := range bars1h {
		if b.Close <= 0 || math.IsNaN(b.Close) {
			continue
		}
		hourKey := b.BucketTs.UTC().Truncate(time.Hour).Unix()
		if _, covered := hoursWith1m[hourKey]; covered {
			continue
		}
		selected = append(selected, b)
	}

	if len(selected) == 0 {
		return OutcomeMetrics{}, false
	}

	sort.Slice(selected, func(i, j int) bool {
		return selected[i].BucketTs.Before(selected[j].BucketTs)
	})

	maxHigh := priceAtTrig
	minLow := priceAtTrig
	for _, b := range selected {
		hi := b.High
		if b.Open > hi {
			hi = b.Open
		}
		if b.Close > hi {
			hi = b.Close
		}
		if hi > maxHigh {
			maxHigh = hi
		}

		lo := b.Low
		if lo <= 0 || (b.Open > 0 && b.Open < lo) {
			if b.Open > 0 {
				lo = b.Open
			}
		}
		if lo <= 0 || (b.Close > 0 && b.Close < lo) {
			lo = b.Close
		}
		if lo > 0 && lo < minLow {
			minLow = lo
		}
	}

	endClose := selected[len(selected)-1].Close
	ret := (endClose - priceAtTrig) / priceAtTrig
	mfe := math.Max(0, (maxHigh-priceAtTrig)/priceAtTrig)
	mdd := math.Min(0, (minLow-priceAtTrig)/priceAtTrig)

	return OutcomeMetrics{
		Ret: ret,
		MFE: mfe,
		MDD: mdd,
	}, true
}
