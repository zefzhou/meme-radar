package algoclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const maxResponseBytes = 8 << 20 // 8 MiB safety cap

// Bar1h is a single 1-hour OHLCV bar sent to meme-algo.
type Bar1h struct {
	TsMs    int64   `json:"ts_ms"`
	Open    float64 `json:"open"`
	High    float64 `json:"high"`
	Low     float64 `json:"low"`
	Close   float64 `json:"close"`
	VolUSD  float64 `json:"vol_usd"`
	BaseVol float64 `json:"base_vol"`
}

// DetectBatchItem describes one token's L1 feature inputs for batch detection.
type DetectBatchItem struct {
	Token        string   `json:"token"`
	Symbol       string   `json:"symbol"`
	Stage        string   `json:"stage"`
	Progress     float64  `json:"progress"`
	MCUSD        float64  `json:"mc_usd"`
	LPUSD        *float64 `json:"lp_usd"`
	TokenAgeH    float64  `json:"token_age_h"`
	MigratedAgeH *float64 `json:"migrated_age_h"`
	Vol5m        float64  `json:"vol_5m"`
	Vol1h        float64  `json:"vol_1h"`
	Bars1h       []Bar1h  `json:"bars_1h"`
}

// DetectBatchRequest is the POST /v1/radar/detect-batch payload.
type DetectBatchRequest struct {
	Items []DetectBatchItem `json:"items"`
}

// DetectBatchResult is the detection and risk output for one token.
type DetectBatchResult struct {
	Token         string             `json:"token"`
	Triggered     bool               `json:"triggered"`
	Track         string             `json:"track"`
	TriggerReason string             `json:"trigger_reason"`
	AnomalyZ      float64            `json:"anomaly_z"`
	FeaturesL1    map[string]float64 `json:"features_l1"`
	Risk4hScore   *float64           `json:"risk_4h_score"`
	Risk24hScore  *float64           `json:"risk_24h_score"`
	RiskTier      string             `json:"risk_tier"`
	RiskFactors   []string           `json:"risk_factors"`
}

// DetectBatchResponse is the response from POST /v1/radar/detect-batch.
type DetectBatchResponse struct {
	AlgoVersion string              `json:"algo_version"`
	Results     []DetectBatchResult `json:"results"`
}

// TradeItem is one 4h swap record sent to POST /v1/attribution/drilldown.
type TradeItem struct {
	TsMs     int64   `json:"ts_ms"`
	Wallet   string  `json:"wallet"`
	Side     string  `json:"side"`
	USD      float64 `json:"usd"`
	PriceUSD float64 `json:"price_usd"`
	MevFlag  string  `json:"mev_flag"`
}

// DrilldownRequest is the POST /v1/attribution/drilldown payload.
type DrilldownRequest struct {
	Token          string      `json:"token"`
	MCUSD          float64     `json:"mc_usd"`
	LPUSD          *float64    `json:"lp_usd"`
	Trades4h       []TradeItem `json:"trades_4h"`
	KnownOpWallets []string    `json:"known_op_wallets"`
}

// DrilldownResponse is the attribution output from POST /v1/attribution/drilldown.
type DrilldownResponse struct {
	AlgoVersion   string  `json:"algo_version"`
	AttrLabel     string  `json:"attr_label"`
	WashRatio4h   float64 `json:"wash_ratio_4h"`
	NetFlow4h     float64 `json:"net_flow_4h"`
	LargeNet4h    float64 `json:"large_net_4h"`
	Top1Buy4h     float64 `json:"top1_buy_4h"`
	Top1Sell4h    float64 `json:"top1_sell_4h"`
	PosMajWallets int     `json:"pos_maj_wallets"`
	NegMajWallets int     `json:"neg_maj_wallets"`
	ATSDiv4h      float64 `json:"ats_div_4h"`
	Traders4h     int     `json:"traders_4h"`
	Vol4h         float64 `json:"vol_4h"`
	KnownOpHit    bool    `json:"known_op_hit"`
	Summary       string  `json:"summary"`
}

// RiskScoreRequest is the POST /v1/risk/score payload.
type RiskScoreRequest struct {
	Token        string             `json:"token"`
	Track        string             `json:"track,omitempty"`
	Stage        string             `json:"stage,omitempty"`
	MCUSD        float64            `json:"mc_usd"`
	LPUSD        *float64           `json:"lp_usd"`
	TokenAgeH    float64            `json:"token_age_h"`
	MigratedAgeH float64            `json:"migrated_age_h"`
	FeaturesL1   map[string]float64 `json:"features_l1,omitempty"`
	Bars1h       []Bar1h            `json:"bars_1h,omitempty"`
}

// RiskScoreResponse is the output from POST /v1/risk/score.
type RiskScoreResponse struct {
	AlgoVersion  string             `json:"algo_version"`
	Risk4hScore  *float64           `json:"risk_4h_score"`
	Risk24hScore *float64           `json:"risk_24h_score"`
	RiskTier     string             `json:"risk_tier"`
	RiskFactors  []string           `json:"risk_factors"`
	FeaturesL1   map[string]float64 `json:"features_l1,omitempty"`
}

// Client is a thin HTTP client for meme-algo.
type Client struct {
	baseURL string
	hc      *http.Client
}

// NewClient creates a meme-algo HTTP client.
func NewClient(baseURL string, timeout time.Duration, hc *http.Client) *Client {
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	return &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		hc:      hc,
	}
}

// DetectBatch calls POST /v1/radar/detect-batch.
func (c *Client) DetectBatch(ctx context.Context, req DetectBatchRequest) (*DetectBatchResponse, error) {
	if req.Items == nil {
		req.Items = []DetectBatchItem{}
	}
	for i := range req.Items {
		if req.Items[i].Bars1h == nil {
			req.Items[i].Bars1h = []Bar1h{}
		}
	}
	var resp DetectBatchResponse
	if err := c.postJSON(ctx, "/v1/radar/detect-batch", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Drilldown calls POST /v1/attribution/drilldown.
func (c *Client) Drilldown(ctx context.Context, req DrilldownRequest) (*DrilldownResponse, error) {
	if req.Trades4h == nil {
		req.Trades4h = []TradeItem{}
	}
	if req.KnownOpWallets == nil {
		req.KnownOpWallets = []string{}
	}
	var resp DrilldownResponse
	if err := c.postJSON(ctx, "/v1/attribution/drilldown", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ScoreRisk calls POST /v1/risk/score.
func (c *Client) ScoreRisk(ctx context.Context, req RiskScoreRequest) (*RiskScoreResponse, error) {
	var resp RiskScoreResponse
	if err := c.postJSON(ctx, "/v1/risk/score", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) postJSON(ctx context.Context, path string, in any, out any) error {
	if c.baseURL == "" {
		return fmt.Errorf("algoclient: base URL is empty")
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("algoclient: marshal %s: %w", path, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("algoclient: new request %s: %w", path, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", "meme-radar/0.1")

	resp, err := c.hc.Do(httpReq)
	if err != nil {
		return fmt.Errorf("algoclient: post %s: %w", path, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("algoclient: read %s response: %w", path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return fmt.Errorf("algoclient: %s returned HTTP %d: %s", path, resp.StatusCode, snippet)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("algoclient: decode %s response: %w", path, err)
	}
	return nil
}
