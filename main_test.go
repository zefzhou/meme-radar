package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/zefzhou/meme-radar/internal/config"
	"github.com/zefzhou/meme-radar/internal/store"
)

type stubQueryStore struct {
	pingErr    error
	lastFilter store.EventFilter
	events     []store.RadarEvent
	lastMode   string
	lastDays   int
	scorecard  []store.ScorecardRow
}

func (s *stubQueryStore) Ping(ctx context.Context) error { return s.pingErr }

func (s *stubQueryStore) QueryRadarEvents(ctx context.Context, filter store.EventFilter) ([]store.RadarEvent, error) {
	s.lastFilter = filter
	return s.events, nil
}

func (s *stubQueryStore) QueryScorecard(ctx context.Context, runMode string, days int) ([]store.ScorecardRow, error) {
	s.lastMode = runMode
	s.lastDays = days
	return s.scorecard, nil
}

func TestHTTPRoutes(t *testing.T) {
	med4 := 0.12
	st := &stubQueryStore{
		events: []store.RadarEvent{
			{EventID: "ev-1", RunMode: "live", TokenAddress: "0xabc", Symbol: "TEST", Track: config.Track1OldInner, TriggeredAt: time.Now().UTC(), AttrLabel: "smart_accum"},
		},
		scorecard: []store.ScorecardRow{
			{Track: config.Track1OldInner, AttrLabel: "smart_accum", Count: 5, Backfilled4hCount: 5, Backfilled24hCount: 4, MedRet4h: &med4},
		},
	}

	h := newHTTPHandler(serverDeps{
		cfg:    config.Default(),
		store:  st,
		status: &runtimeStatus{},
	})

	t.Run("healthz_ok", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
	})

	t.Run("healthz_db_down", func(t *testing.T) {
		st.pingErr = errors.New("connection refused")
		defer func() { st.pingErr = nil }()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
	})

	t.Run("events_query", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/v1/radar/events?run_mode=live&track=track1&attr_label=smart_accum&token=0xabc&from_ms=1700000000000&limit=25", nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if st.lastFilter.Track != config.Track1OldInner || st.lastFilter.Limit != 25 || st.lastFilter.FromMs != 1700000000000 {
			t.Fatalf("unexpected filter: %+v", st.lastFilter)
		}
		var body struct {
			Count  int                `json:"count"`
			Events []store.RadarEvent `json:"events"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.Count != 1 || len(body.Events) != 1 || body.Events[0].EventID != "ev-1" {
			t.Fatalf("unexpected body: %+v", body)
		}
	})

	t.Run("events_invalid_limit", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/radar/events?limit=abc", nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("scorecard", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/radar/scorecard?run_mode=backtest&days=14", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if st.lastMode != "backtest" || st.lastDays != 14 {
			t.Fatalf("unexpected scorecard query: mode=%q days=%d", st.lastMode, st.lastDays)
		}
	})

	t.Run("tracks", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/radar/tracks", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var body struct {
			Tracks []config.TrackDescriptor `json:"tracks"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if len(body.Tracks) != 4 {
			t.Fatalf("len(tracks) = %d, want 4", len(body.Tracks))
		}
		if !body.Tracks[0].PushEnabled || !body.Tracks[1].PushEnabled || body.Tracks[2].PushEnabled || body.Tracks[3].PushEnabled {
			t.Fatalf("unexpected default track push flags: %+v", body.Tracks)
		}
		if body.Tracks[3].GlobalCapCount != 10 || body.Tracks[3].GlobalCapWindowSec != 600 {
			t.Fatalf("unexpected track4 cap: %+v", body.Tracks[3])
		}
	})
}
