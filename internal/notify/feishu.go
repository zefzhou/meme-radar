package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RadarAlert carries the structured payload rendered into a Feishu interactive card.
type RadarAlert struct {
	EventID       string
	TokenAddress  string
	Symbol        string
	Track         string
	TriggeredAt   time.Time
	MCUSD         float64
	LPUSD         *float64
	PriceAtTrig   float64
	TokenAgeH     float64
	MigratedAgeH  float64
	AnomalyZ      float64
	TriggerReason string
	Risk4hScore   *float64
	Risk24hScore  *float64
	RiskTier      string
	RiskFactors   []string
	AttrLabel     string
	WashRatio4h   *float64
	NetFlow4h     *float64
	LargeNet4h    *float64
	Top1Buy4h     *float64
	Top1Sell4h    *float64
	PosMajWallets *int
	NegMajWallets *int
	ATSDiv4h      *float64
	Traders4h     *int
	Vol4h         *float64
	KnownOpHit    bool
	Summary       string
}

// FeishuClient posts interactive radar alert cards to a Feishu custom bot webhook.
type FeishuClient struct {
	webhookURL string
	secret     string
	hc         *http.Client
	now        func() time.Time
}

// NewFeishuClient constructs a FeishuClient. When webhookURL is empty, SendRadarAlert is a safe no-op.
func NewFeishuClient(webhookURL, secret string, timeout time.Duration, hc *http.Client) *FeishuClient {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	return &FeishuClient{
		webhookURL: strings.TrimSpace(webhookURL),
		secret:     strings.TrimSpace(secret),
		hc:         hc,
		now:        time.Now,
	}
}

// Enabled reports whether a non-empty webhook URL is configured.
func (c *FeishuClient) Enabled() bool {
	return c != nil && c.webhookURL != ""
}

// Sign computes the exact Feishu custom bot v2 signature:
// base64(hmac_sha256(key = timestamp + "\n" + secret, msg = "")).
func Sign(timestamp, secret string) (string, error) {
	mac := hmac.New(sha256.New, []byte(timestamp+"\n"+secret))
	if _, err := mac.Write(nil); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// SendRadarAlert sends an interactive Feishu card for a triggered radar event.
// Returns nil without performing any HTTP request when webhookURL is empty.
func (c *FeishuClient) SendRadarAlert(ctx context.Context, alert RadarAlert) error {
	if !c.Enabled() {
		return nil
	}

	at := alert.TriggeredAt
	if at.IsZero() {
		at = c.now().UTC()
	}

	bodyMap := buildRadarCard(alert, at)
	if c.secret != "" {
		ts := strconv.FormatInt(c.now().Unix(), 10)
		sig, err := Sign(ts, c.secret)
		if err != nil {
			return fmt.Errorf("feishu: sign: %w", err)
		}
		bodyMap["timestamp"] = ts
		bodyMap["sign"] = sig
	}

	payload, err := json.Marshal(bodyMap)
	if err != nil {
		return fmt.Errorf("feishu: marshal card: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.webhookURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("feishu: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("User-Agent", "meme-radar/0.1")

	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("feishu: post webhook: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("feishu: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var apiResp struct {
		Code       int    `json:"code"`
		StatusCode int    `json:"StatusCode"`
		Msg        string `json:"msg"`
		StatusMsg  string `json:"StatusMessage"`
	}
	if err := json.Unmarshal(respBody, &apiResp); err == nil {
		if apiResp.Code != 0 {
			return fmt.Errorf("feishu: code=%d msg=%s", apiResp.Code, apiResp.Msg)
		}
		if apiResp.StatusCode != 0 {
			return fmt.Errorf("feishu: status_code=%d msg=%s", apiResp.StatusCode, apiResp.StatusMsg)
		}
	}
	return nil
}

func buildRadarCard(a RadarAlert, at time.Time) map[string]any {
	sym := strings.TrimSpace(a.Symbol)
	if sym == "" {
		sym = shortAddr(a.TokenAddress)
	}

	template := "blue"
	switch strings.ToLower(strings.TrimSpace(a.RiskTier)) {
	case "high":
		template = "red"
	case "low":
		template = "green"
	default:
		switch strings.ToLower(strings.TrimSpace(a.Track)) {
		case "track1_old_inner", "track1":
			template = "turquoise"
		case "track2_old_revival", "track2":
			template = "blue"
		case "track3_mid_24_72h", "track3":
			template = "orange"
		case "track4_fresh_pvp", "track4":
			template = "purple"
		}
	}

	var md strings.Builder
	fmt.Fprintf(&md, "**Token**: `%s` (**%s**)\n", a.TokenAddress, sym)
	fmt.Fprintf(&md, "**Track**: `%s`  |  **Attribution**: `%s`", a.Track, a.AttrLabel)
	if a.KnownOpHit {
		md.WriteString("  |  **KnownOp**: `HIT`")
	}
	md.WriteString("\n")
	fmt.Fprintf(&md, "**MC**: `$%s`  |  **LP**: `%s`  |  **Price**: `$%.8g`\n",
		formatUSD(a.MCUSD), formatOptUSD(a.LPUSD), a.PriceAtTrig)
	fmt.Fprintf(&md, "**Age**: `%.1fh` (migrated `%.1fh`)  |  **Anomaly Z**: `%.2f`\n",
		a.TokenAgeH, a.MigratedAgeH, a.AnomalyZ)
	fmt.Fprintf(&md, "**Risk**: tier=`%s`, 4h=`%s`, 24h=`%s`",
		a.RiskTier, formatOptFloat(a.Risk4hScore, "%.2f"), formatOptFloat(a.Risk24hScore, "%.2f"))
	if len(a.RiskFactors) > 0 {
		fmt.Fprintf(&md, " (`%s`)", strings.Join(a.RiskFactors, ", "))
	}
	md.WriteString("\n")

	fmt.Fprintf(&md, "**4h Flow**: vol=`%s`, net=`%s`, large_net=`%s`, wash=`%s`, top1_buy=`%s`, pos_maj=`%s`, ats_div=`%s`\n",
		formatOptUSD(a.Vol4h),
		formatOptSignedUSD(a.NetFlow4h),
		formatOptSignedUSD(a.LargeNet4h),
		formatOptPct(a.WashRatio4h),
		formatOptPct(a.Top1Buy4h),
		formatOptInt(a.PosMajWallets),
		formatOptFloat(a.ATSDiv4h, "%.2f"),
	)
	if strings.TrimSpace(a.TriggerReason) != "" {
		fmt.Fprintf(&md, "**Trigger**: %s\n", strings.TrimSpace(a.TriggerReason))
	}
	if strings.TrimSpace(a.Summary) != "" {
		fmt.Fprintf(&md, "**Summary**: %s\n", strings.TrimSpace(a.Summary))
	}
	fmt.Fprintf(&md, "**Event**: `%s`  |  **UTC**: `%s`", a.EventID, at.UTC().Format(time.RFC3339))

	title := fmt.Sprintf("[Radar:%s] %s | %s", a.Track, sym, a.AttrLabel)
	return map[string]any{
		"msg_type": "interactive",
		"card": map[string]any{
			"schema": "2.0",
			"header": map[string]any{
				"template": template,
				"title": map[string]any{
					"tag":     "plain_text",
					"content": title,
				},
			},
			"body": map[string]any{
				"elements": []any{
					map[string]any{
						"tag":     "markdown",
						"content": strings.TrimSpace(md.String()),
					},
				},
			},
		},
	}
}

func shortAddr(addr string) string {
	a := strings.TrimSpace(addr)
	if len(a) <= 12 {
		return a
	}
	return a[:6] + "..." + a[len(a)-4:]
}

func formatUSD(v float64) string {
	abs := v
	if abs < 0 {
		abs = -abs
	}
	switch {
	case abs >= 1e6:
		return fmt.Sprintf("%.2fM", v/1e6)
	case abs >= 1e3:
		return fmt.Sprintf("%.1fK", v/1e3)
	default:
		return fmt.Sprintf("%.0f", v)
	}
}

func formatOptUSD(v *float64) string {
	if v == nil {
		return "N/A"
	}
	return "$" + formatUSD(*v)
}

func formatOptSignedUSD(v *float64) string {
	if v == nil {
		return "N/A"
	}
	if *v >= 0 {
		return "+$" + formatUSD(*v)
	}
	return "-$" + formatUSD(-*v)
}

func formatOptPct(v *float64) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf("%.1f%%", (*v)*100)
}

func formatOptFloat(v *float64, layout string) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf(layout, *v)
}

func formatOptInt(v *int) string {
	if v == nil {
		return "N/A"
	}
	return strconv.Itoa(*v)
}
