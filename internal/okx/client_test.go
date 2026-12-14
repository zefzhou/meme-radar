package okx

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFetchTokenTradesPaginationHeadersAndClamp(t *testing.T) {
	fixedNow := time.UnixMilli(1700000000000)
	var seenPages int
	var seenEndMs []int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPages++
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		if r.URL.Path != "/v2/tokens/bsc/0xdeadbeef/trades/query" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer tok-123" {
			t.Errorf("Authorization = %q", got)
		}
		if got := r.Header.Get("User-Agent"); got != "meme-radar/0.1" {
			t.Errorf("User-Agent = %q", got)
		}
		if got := r.Header.Get("X-Priority-Lane"); got != "P2" {
			t.Errorf("X-Priority-Lane = %q", got)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q", got)
		}

		var body tradesQueryReq
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode req: %v", err)
		}
		seenEndMs = append(seenEndMs, body.TimeRange.EndMs)
		if body.Page.Limit != 100 {
			t.Errorf("page.limit = %d, want 100", body.Page.Limit)
		}

		w.Header().Set("Content-Type", "application/json")
		switch seenPages {
		case 1:
			if body.Page.Cursor != "" {
				t.Errorf("page 1 cursor = %q, want empty", body.Page.Cursor)
			}
			_, _ = w.Write([]byte(`{
				"data": {
					"items": [
						{"event_time_ms": 1699999900000, "wallet": "0xAAA", "side": "BUY", "trade_value_usd": "1250.50", "price_usd": "0.0012", "mev_flag": "0"}
					],
					"page": {"next_cursor": "cur-2", "has_more": true}
				}
			}`))
		case 2:
			if body.Page.Cursor != "cur-2" {
				t.Errorf("page 2 cursor = %q, want cur-2", body.Page.Cursor)
			}
			_, _ = w.Write([]byte(`{
				"data": {
					"items": [
						{"event_time_ms": 1699999800000, "wallet": "0xBBB", "side": "sell", "trade_value_usd": 400.25, "price_usd": 0.0011, "mev_flag": true}
					],
					"page": {"next_cursor": "cur-3", "has_more": true}
				}
			}`))
		case 3:
			if body.Page.Cursor != "cur-3" {
				t.Errorf("page 3 cursor = %q, want cur-3", body.Page.Cursor)
			}
			_, _ = w.Write([]byte(`{
				"data": {
					"items": [
						{"event_time_ms": 1699999700000, "wallet": "0xCCC", "side": "buy", "trade_value_usd": "", "price_usd": null, "mev_flag": ""}
					],
					"page": {"next_cursor": "cur-4", "has_more": true}
				}
			}`))
		default:
			t.Errorf("unexpected extra page %d beyond maxPages=3", seenPages)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	c := NewClient(Options{
		BaseURL:     srv.URL,
		BearerToken: "tok-123",
		HTTPClient:  srv.Client(),
		Now:         func() time.Time { return fixedNow },
	})

	// Pass endMs in the future; client must clamp to fixedNow once for all pages.
	trades, err := c.FetchTokenTrades(context.Background(), "0xDeAdBeEf", fixedNow.UnixMilli()-3600_000, fixedNow.UnixMilli()+60_000, 3)
	if err != nil {
		t.Fatalf("FetchTokenTrades error: %v", err)
	}
	if seenPages != 3 {
		t.Fatalf("seenPages = %d, want 3", seenPages)
	}
	for i, endMs := range seenEndMs {
		if endMs != fixedNow.UnixMilli() {
			t.Fatalf("page %d end_ms = %d, want clamped %d", i+1, endMs, fixedNow.UnixMilli())
		}
	}
	if len(trades) != 3 {
		t.Fatalf("len(trades) = %d, want 3", len(trades))
	}
	if trades[0].Wallet != "0xaaa" || trades[0].Side != "buy" || trades[0].ValueUSD != 1250.50 || trades[0].PriceUSD != 0.0012 || trades[0].MevFlag != "0" {
		t.Fatalf("unexpected trade[0]: %+v", trades[0])
	}
	if trades[1].Wallet != "0xbbb" || trades[1].ValueUSD != 400.25 || trades[1].MevFlag != "true" {
		t.Fatalf("unexpected trade[1]: %+v", trades[1])
	}
	if trades[2].ValueUSD != 0 || trades[2].PriceUSD != 0 {
		t.Fatalf("unexpected trade[2]: %+v", trades[2])
	}
}
