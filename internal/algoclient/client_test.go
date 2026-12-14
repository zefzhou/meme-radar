package algoclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDetectBatchDrilldownAndScoreRisk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/radar/detect-batch":
			var req DetectBatchRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode detect-batch: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if len(req.Items) != 1 || req.Items[0].Token != "0xabc" || len(req.Items[0].Bars1h) != 1 {
				t.Errorf("unexpected detect-batch payload: %+v", req)
			}
			_, _ = w.Write([]byte(`{
				"algo_version": "v1.2.0",
				"results": [{
					"token": "0xabc",
					"triggered": true,
					"track": "track2_old_revival",
					"trigger_reason": "vol_z>3.5",
					"anomaly_z": 4.2,
					"features_l1": {"vol_ratio": 5.1},
					"risk_4h_score": 0.25,
					"risk_24h_score": 0.40,
					"risk_tier": "low",
					"risk_factors": ["thin_lp"]
				}]
			}`))
		case "/v1/attribution/drilldown":
			var req DrilldownRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode drilldown: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.Token != "0xabc" || len(req.Trades4h) != 1 || len(req.KnownOpWallets) != 1 {
				t.Errorf("unexpected drilldown payload: %+v", req)
			}
			_, _ = w.Write([]byte(`{
				"algo_version": "v1.2.0",
				"attr_label": "smart_accum",
				"wash_ratio_4h": 0.08,
				"net_flow_4h": 14500.5,
				"large_net_4h": 9200.0,
				"top1_buy_4h": 0.22,
				"top1_sell_4h": 0.05,
				"pos_maj_wallets": 4,
				"neg_maj_wallets": 1,
				"ats_div_4h": 1.8,
				"traders_4h": 67,
				"vol_4h": 48000.0,
				"known_op_hit": true,
				"summary": "Concentrated smart accumulation"
			}`))
		case "/v1/risk/score":
			_, _ = w.Write([]byte(`{
				"algo_version": "v1.2.0",
				"risk_4h_score": 0.72,
				"risk_24h_score": 0.81,
				"risk_tier": "high",
				"risk_factors": ["lp_ratio_low", "fast_spike"]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, 5*time.Second, srv.Client())
	lp := 42000.0
	migAge := 100.0

	detResp, err := client.DetectBatch(context.Background(), DetectBatchRequest{
		Items: []DetectBatchItem{{
			Token: "0xabc", Symbol: "TEST", Stage: "outer", MCUSD: 250000, LPUSD: &lp,
			TokenAgeH: 120, MigratedAgeH: &migAge, Vol5m: 3200, Vol1h: 19000,
			Bars1h: []Bar1h{{TsMs: 1700000000000, Open: 0.001, High: 0.002, Low: 0.0009, Close: 0.0018, VolUSD: 19000, BaseVol: 1e7}},
		}},
	})
	if err != nil {
		t.Fatalf("DetectBatch error: %v", err)
	}
	if detResp.AlgoVersion != "v1.2.0" || len(detResp.Results) != 1 || !detResp.Results[0].Triggered {
		t.Fatalf("unexpected DetectBatch resp: %+v", detResp)
	}
	if detResp.Results[0].Risk4hScore == nil || *detResp.Results[0].Risk4hScore != 0.25 {
		t.Fatalf("unexpected Risk4hScore: %v", detResp.Results[0].Risk4hScore)
	}

	ddResp, err := client.Drilldown(context.Background(), DrilldownRequest{
		Token: "0xabc", MCUSD: 250000, LPUSD: &lp,
		Trades4h:       []TradeItem{{TsMs: 1700000000000, Wallet: "0x1", Side: "buy", USD: 1200, PriceUSD: 0.0018, MevFlag: "0"}},
		KnownOpWallets: []string{"0x1"},
	})
	if err != nil {
		t.Fatalf("Drilldown error: %v", err)
	}
	if ddResp.AttrLabel != "smart_accum" || !ddResp.KnownOpHit || ddResp.PosMajWallets != 4 {
		t.Fatalf("unexpected Drilldown resp: %+v", ddResp)
	}

	riskResp, err := client.ScoreRisk(context.Background(), RiskScoreRequest{
		Token: "0xabc", MCUSD: 250000, LPUSD: &lp,
	})
	if err != nil {
		t.Fatalf("ScoreRisk error: %v", err)
	}
	if riskResp.RiskTier != "high" || len(riskResp.RiskFactors) != 2 {
		t.Fatalf("unexpected ScoreRisk resp: %+v", riskResp)
	}
}
