package notify

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFeishuNoOpWhenWebhookEmpty(t *testing.T) {
	c := NewFeishuClient("", "sec", time.Second, nil)
	if c.Enabled() {
		t.Fatalf("expected Enabled()=false when webhook URL is empty")
	}
	if err := c.SendRadarAlert(context.Background(), RadarAlert{EventID: "ev1"}); err != nil {
		t.Fatalf("expected no-op nil error, got %v", err)
	}
}

func TestFeishuSendRadarAlertAndSign(t *testing.T) {
	fixedNow := time.Unix(1700000123, 0).UTC()
	var captured map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&captured); err != nil {
			t.Errorf("decode webhook body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok"}`))
	}))
	defer srv.Close()

	c := NewFeishuClient(srv.URL, "my-feishu-secret", 5*time.Second, srv.Client())
	c.now = func() time.Time { return fixedNow }

	lp := 35000.0
	wash := 0.12
	netFlow := 8500.0
	posMaj := 3
	err := c.SendRadarAlert(context.Background(), RadarAlert{
		EventID:       "live:track1_old_inner:0xabc:1700000123000",
		TokenAddress:  "0xabc",
		Symbol:        "MEME",
		Track:         "track1_old_inner",
		TriggeredAt:   fixedNow,
		MCUSD:         180000,
		LPUSD:         &lp,
		PriceAtTrig:   0.00018,
		TokenAgeH:     50,
		MigratedAgeH:  0,
		AnomalyZ:      4.5,
		RiskTier:      "low",
		AttrLabel:     "smart_accum",
		WashRatio4h:   &wash,
		NetFlow4h:     &netFlow,
		PosMajWallets: &posMaj,
		KnownOpHit:    true,
		Summary:       "Clean smart wallet accumulation",
	})
	if err != nil {
		t.Fatalf("SendRadarAlert error: %v", err)
	}

	if captured["msg_type"] != "interactive" {
		t.Fatalf("msg_type = %v, want interactive", captured["msg_type"])
	}
	wantSig, err := Sign("1700000123", "my-feishu-secret")
	if err != nil {
		t.Fatal(err)
	}
	if captured["timestamp"] != "1700000123" || captured["sign"] != wantSig {
		t.Fatalf("signature mismatch: ts=%v sign=%v want=%s", captured["timestamp"], captured["sign"], wantSig)
	}

	rawCard, _ := json.Marshal(captured["card"])
	if !strings.Contains(string(rawCard), "smart_accum") || !strings.Contains(string(rawCard), "MEME") {
		t.Fatalf("card missing expected details: %s", string(rawCard))
	}
}
