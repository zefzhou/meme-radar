package radar

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/zefzhou/meme-radar/internal/algoclient"
	"github.com/zefzhou/meme-radar/internal/config"
	"github.com/zefzhou/meme-radar/internal/notify"
	"github.com/zefzhou/meme-radar/internal/okx"
	"github.com/zefzhou/meme-radar/internal/store"
)

type fakeStore struct {
	mu      sync.Mutex
	active  []store.ActiveTokenInput
	events  []store.RadarEvent
	pushed  map[string]bool
	listErr error
}

func (f *fakeStore) ListActiveTokenInputs(ctx context.Context, lookbackHours int, limit int) ([]store.ActiveTokenInput, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.active, nil
}

func (f *fakeStore) InsertRadarEvent(ctx context.Context, ev store.RadarEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, ev)
	return nil
}

func (f *fakeStore) MarkEventPushed(ctx context.Context, eventID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pushed == nil {
		f.pushed = map[string]bool{}
	}
	f.pushed[eventID] = true
	for i := range f.events {
		if f.events[i].EventID == eventID {
			f.events[i].Pushed = true
		}
	}
	return nil
}

type fakeAlgo struct {
	detectFn    func(req algoclient.DetectBatchRequest) (*algoclient.DetectBatchResponse, error)
	drilldownFn func(req algoclient.DrilldownRequest) (*algoclient.DrilldownResponse, error)
}

func (f *fakeAlgo) DetectBatch(ctx context.Context, req algoclient.DetectBatchRequest) (*algoclient.DetectBatchResponse, error) {
	return f.detectFn(req)
}

func (f *fakeAlgo) Drilldown(ctx context.Context, req algoclient.DrilldownRequest) (*algoclient.DrilldownResponse, error) {
	return f.drilldownFn(req)
}

type fakeOKX struct {
	fetchFn func(addr string, startMs, endMs int64, maxPages int) ([]okx.Trade, error)
}

func (f *fakeOKX) FetchTokenTrades(ctx context.Context, addr string, startMs, endMs int64, maxPages int) ([]okx.Trade, error) {
	if f.fetchFn != nil {
		return f.fetchFn(addr, startMs, endMs, maxPages)
	}
	return []okx.Trade{{EventTimeMs: endMs - 1000, Wallet: "0xw1", Side: "buy", ValueUSD: 500, PriceUSD: 0.01}}, nil
}

type fakeNotifier struct {
	enabled bool
	alerts  []notify.RadarAlert
	err     error
}

func (f *fakeNotifier) Enabled() bool { return f.enabled }

func (f *fakeNotifier) SendRadarAlert(ctx context.Context, alert notify.RadarAlert) error {
	if f.err != nil {
		return f.err
	}
	f.alerts = append(f.alerts, alert)
	return nil
}

func TestRunTickOrchestrationPushFiltersAndCooldown(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	lp := 40000.0
	r4 := 0.25
	r24 := 0.35

	st := &fakeStore{
		active: []store.ActiveTokenInput{
			{TokenAddress: "0x1", Symbol: "GOOD", Stage: "inner", PriceUSD: 0.001, MCUSD: 100000, LPUSD: &lp, CreatedAtMs: now.Add(-50 * time.Hour).UnixMilli()},
			{TokenAddress: "0x2", Symbol: "WASH", Stage: "outer", PriceUSD: 0.002, MCUSD: 200000, LPUSD: &lp, CreatedAtMs: now.Add(-100 * time.Hour).UnixMilli()},
			{TokenAddress: "0x3", Symbol: "MID", Stage: "outer", PriceUSD: 0.003, MCUSD: 300000, LPUSD: &lp, CreatedAtMs: now.Add(-48 * time.Hour).UnixMilli()},
			{TokenAddress: "0x4", Symbol: "FAILOKX", Stage: "outer", PriceUSD: 0.004, MCUSD: 400000, LPUSD: &lp},
		},
	}

	algo := &fakeAlgo{
		detectFn: func(req algoclient.DetectBatchRequest) (*algoclient.DetectBatchResponse, error) {
			return &algoclient.DetectBatchResponse{
				AlgoVersion: "v1.0.0",
				Results: []algoclient.DetectBatchResult{
					{Token: "0x1", Triggered: true, Track: "track1_old_inner", AnomalyZ: 4.1, Risk4hScore: &r4, Risk24hScore: &r24, RiskTier: "low"},
					{Token: "0x2", Triggered: true, Track: "track2_old_revival", AnomalyZ: 3.9, RiskTier: "medium"},
					{Token: "0x3", Triggered: true, Track: "track3_mid_24_72h", AnomalyZ: 3.6, RiskTier: "medium"},
					{Token: "0x4", Triggered: true, Track: "track1_old_inner", AnomalyZ: 4.0, RiskTier: "medium"},
				},
			}, nil
		},
		drilldownFn: func(req algoclient.DrilldownRequest) (*algoclient.DrilldownResponse, error) {
			switch req.Token {
			case "0x1":
				return &algoclient.DrilldownResponse{AlgoVersion: "v1.0.1", AttrLabel: "smart_accum", WashRatio4h: 0.05, Top1Buy4h: 0.18, PosMajWallets: 4, Summary: "Smart money entry"}, nil
			case "0x2":
				return &algoclient.DrilldownResponse{AlgoVersion: "v1.0.1", AttrLabel: "wash_churn", WashRatio4h: 0.85, Summary: "Wash trading"}, nil
			case "0x3":
				return &algoclient.DrilldownResponse{AlgoVersion: "v1.0.1", AttrLabel: "smart_accum", Summary: "Track 3 push disabled"}, nil
			default:
				return &algoclient.DrilldownResponse{AttrLabel: "unknown"}, nil
			}
		},
	}

	okxCli := &fakeOKX{
		fetchFn: func(addr string, startMs, endMs int64, maxPages int) ([]okx.Trade, error) {
			if addr == "0x4" {
				return nil, errors.New("upstream timeout")
			}
			return []okx.Trade{{EventTimeMs: endMs - 5000, Wallet: "0xw", Side: "buy", ValueUSD: 1500, PriceUSD: 0.001}}, nil
		},
	}

	notif := &fakeNotifier{enabled: true}
	cfg := config.Default() // Track1 push=true, Track2 push=true, Track3 push=false, Track4 push=false

	eng := NewEngine(Options{
		Config:   cfg,
		Store:    st,
		Algo:     algo,
		OKX:      okxCli,
		Notifier: notif,
		Now:      func() time.Time { return now },
	})

	stats, err := eng.RunTick(context.Background())
	if err == nil {
		t.Fatalf("expected non-nil joined error from 0x4 OKX failure")
	}
	if stats.ScannedTokens != 4 || stats.Triggered != 4 || stats.Recorded != 4 || stats.Pushed != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(notif.alerts) != 1 || notif.alerts[0].TokenAddress != "0x1" {
		t.Fatalf("expected only 0x1 pushed, got %+v", notif.alerts)
	}
	if !st.pushed[st.events[0].EventID] {
		t.Fatalf("expected 0x1 marked pushed in store")
	}
	if st.events[1].AttrLabel != "wash_churn" || st.events[1].Pushed {
		t.Fatalf("0x2 wash_churn must not be pushed: %+v", st.events[1])
	}
	if st.events[2].Track != config.Track3Mid2472h || st.events[2].Pushed {
		t.Fatalf("0x3 track3 (push disabled) must not be pushed: %+v", st.events[2])
	}
	if st.events[3].AttrLabel != "error_okx_fetch" || st.events[3].Pushed {
		t.Fatalf("0x4 okx error must be recorded unpushed: %+v", st.events[3])
	}

	// Second tick 30 minutes later: all 4 tokens are within cooldown -> all 4 suppressed!
	now = now.Add(30 * time.Minute)
	stats2, err := eng.RunTick(context.Background())
	if err != nil {
		t.Fatalf("second tick unexpected error: %v", err)
	}
	if stats2.Suppressed != 4 || stats2.Recorded != 0 || stats2.Pushed != 0 {
		t.Fatalf("expected all 4 suppressed in cooldown, got %+v", stats2)
	}

	// Advance past Track 1 cooldown (2h total) but still inside Track 2/3 cooldown (4h):
	// 0x1 and 0x4 (track1) should trigger again, while 0x2 and 0x3 remain suppressed!
	now = now.Add(91 * time.Minute)
	okxCli.fetchFn = func(addr string, startMs, endMs int64, maxPages int) ([]okx.Trade, error) {
		return []okx.Trade{{EventTimeMs: endMs - 1000, Wallet: "0xw", Side: "buy", ValueUSD: 500}}, nil
	}
	stats3, err := eng.RunTick(context.Background())
	if err != nil {
		t.Fatalf("third tick unexpected error: %v", err)
	}
	if stats3.Suppressed != 2 || stats3.Recorded != 2 {
		t.Fatalf("expected 2 suppressed (track2/3) and 2 recorded (track1), got %+v", stats3)
	}
}

func TestTrack4SlidingGlobalCap(t *testing.T) {
	now := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	cfg := config.Default() // Track 4 global cap: 10 per 10m

	active := make([]store.ActiveTokenInput, 0, 12)
	results := make([]algoclient.DetectBatchResult, 0, 12)
	for i := 1; i <= 12; i++ {
		addr := fmt.Sprintf("0x%02d", i)
		active = append(active, store.ActiveTokenInput{TokenAddress: addr, Symbol: fmt.Sprintf("T%d", i), PriceUSD: 0.01, MCUSD: 50000})
		results = append(results, algoclient.DetectBatchResult{Token: addr, Triggered: true, Track: "track4_fresh_pvp", AnomalyZ: 4.0})
	}

	st := &fakeStore{active: active}
	algo := &fakeAlgo{
		detectFn: func(req algoclient.DetectBatchRequest) (*algoclient.DetectBatchResponse, error) {
			return &algoclient.DetectBatchResponse{AlgoVersion: "v1", Results: results}, nil
		},
		drilldownFn: func(req algoclient.DrilldownRequest) (*algoclient.DrilldownResponse, error) {
			return &algoclient.DrilldownResponse{AlgoVersion: "v1", AttrLabel: "smart_accum"}, nil
		},
	}

	eng := NewEngine(Options{
		Config:   cfg,
		Store:    st,
		Algo:     algo,
		OKX:      &fakeOKX{},
		Notifier: &fakeNotifier{enabled: false},
		Now:      func() time.Time { return now },
	})

	stats, err := eng.RunTick(context.Background())
	if err != nil {
		t.Fatalf("RunTick error: %v", err)
	}
	if stats.Recorded != 10 || stats.Suppressed != 2 {
		t.Fatalf("Track4 cap expected 10 recorded & 2 suppressed, got %+v", stats)
	}

	// 11 minutes later: Track 4 sliding 10m window cleared, so tokens 11 & 12 (never cooldown-recorded) pass!
	now = now.Add(11 * time.Minute)
	stats2, err := eng.RunTick(context.Background())
	if err != nil {
		t.Fatalf("RunTick2 error: %v", err)
	}
	if stats2.Recorded != 2 || stats2.Suppressed != 10 {
		t.Fatalf("After sliding window expected 2 recorded (0x11, 0x12) & 10 suppressed (cooldown), got %+v", stats2)
	}
}

func TestShouldPushBlocksNoiseLabels(t *testing.T) {
	cfg := config.Default()
	eng := NewEngine(Options{Config: cfg})

	for _, blocked := range []string{"wash_churn", "retail_fomo", "thin_inactive", "pending", "", "error_okx_fetch"} {
		if eng.ShouldPush(config.Track1OldInner, blocked) {
			t.Fatalf("expected ShouldPush(track1, %q) = false", blocked)
		}
	}
	if !eng.ShouldPush(config.Track1OldInner, "smart_accum") {
		t.Fatalf("expected ShouldPush(track1, smart_accum) = true")
	}
	if eng.ShouldPush(config.Track3Mid2472h, "smart_accum") {
		t.Fatalf("expected ShouldPush(track3, smart_accum) = false by default")
	}
}

func TestBuildDetectItemMigratedAgeNullWhenUnknown(t *testing.T) {
	nowMs := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC).UnixMilli()
	itemUnknown := buildDetectItem(store.ActiveTokenInput{
		TokenAddress: "0x1",
		Stage:        "outer",
		CreatedAtMs:  nowMs - int64(80*time.Hour/time.Millisecond),
		MigratedAtMs: 0,
	}, nowMs)
	if itemUnknown.MigratedAgeH != nil {
		t.Fatalf("expected MigratedAgeH=nil when MigratedAtMs=0, got %v", *itemUnknown.MigratedAgeH)
	}

	itemKnown := buildDetectItem(store.ActiveTokenInput{
		TokenAddress: "0x2",
		Stage:        "migrated",
		CreatedAtMs:  nowMs - int64(80*time.Hour/time.Millisecond),
		MigratedAtMs: nowMs - int64(1*time.Hour/time.Millisecond),
	}, nowMs)
	if itemKnown.MigratedAgeH == nil || *itemKnown.MigratedAgeH != 1.0 {
		t.Fatalf("expected MigratedAgeH=1.0, got %v", itemKnown.MigratedAgeH)
	}
}
