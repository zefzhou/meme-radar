package okx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMaxPages  = 3
	defaultPageLimit = 100
	defaultLane      = "P2"
	userAgent        = "meme-radar/0.1"
	maxResponseBytes = 4 << 20 // 4 MiB
)

// Trade is a normalized token swap item parsed from OKX gateway trades/query.
type Trade struct {
	EventTimeMs int64
	Wallet      string
	Side        string
	ValueUSD    float64
	PriceUSD    float64
	MevFlag     string
}

// Client fetches BSC token trade history from the OKX gateway for attribution drilldown.
type Client struct {
	baseURL      string
	bearerToken  string
	priorityLane string
	defaultLimit int
	defaultPages int
	hc           *http.Client
	now          func() time.Time
}

// Options configures the OKX Client.
type Options struct {
	BaseURL      string
	BearerToken  string
	PriorityLane string
	MaxPages     int
	PageLimit    int
	Timeout      time.Duration
	HTTPClient   *http.Client
	Now          func() time.Time
}

// NewClient creates a new OKX trades client.
func NewClient(opts Options) *Client {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	lane := strings.TrimSpace(opts.PriorityLane)
	if lane == "" {
		lane = defaultLane
	}
	maxPages := opts.MaxPages
	if maxPages <= 0 {
		maxPages = defaultMaxPages
	}
	pageLimit := opts.PageLimit
	if pageLimit <= 0 || pageLimit > 100 {
		pageLimit = defaultPageLimit
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Client{
		baseURL:      strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/"),
		bearerToken:  strings.TrimSpace(opts.BearerToken),
		priorityLane: lane,
		defaultLimit: pageLimit,
		defaultPages: maxPages,
		hc:           hc,
		now:          nowFn,
	}
}

type tradesQueryReq struct {
	TimeRange struct {
		StartMs int64 `json:"start_ms"`
		EndMs   int64 `json:"end_ms"`
	} `json:"time_range"`
	Page struct {
		Limit  int    `json:"limit"`
		Cursor string `json:"cursor,omitempty"`
	} `json:"page"`
}

type rawTrade struct {
	EventTimeMs   int64      `json:"event_time_ms"`
	Wallet        string     `json:"wallet"`
	Side          string     `json:"side"`
	TradeValueUSD flexFloat  `json:"trade_value_usd"`
	PriceUSD      flexFloat  `json:"price_usd"`
	MevFlag       flexString `json:"mev_flag"`
}

type tradesQueryResp struct {
	Data struct {
		Items []rawTrade `json:"items"`
		Page  struct {
			NextCursor string `json:"next_cursor"`
			HasMore    bool   `json:"has_more"`
		} `json:"page"`
	} `json:"data"`
}

// FetchTokenTrades queries POST /v2/tokens/bsc/{addr}/trades/query for [startMs, endMs]
// (clamping endMs to now once before pagination) up to maxPages pages.
func (c *Client) FetchTokenTrades(ctx context.Context, addr string, startMs, endMs int64, maxPages int) ([]Trade, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("okx: base URL is empty")
	}
	tokenAddr := strings.ToLower(strings.TrimSpace(addr))
	if tokenAddr == "" {
		return nil, fmt.Errorf("okx: token address is empty")
	}
	if maxPages <= 0 {
		maxPages = c.defaultPages
	}

	// Clamp endMs once per query so cursor pagination stays bound to the exact time range.
	nowMs := c.now().UnixMilli()
	if endMs <= 0 || endMs > nowMs {
		endMs = nowMs
	}
	if startMs < 0 {
		startMs = 0
	}
	if startMs >= endMs {
		return []Trade{}, nil
	}

	endpoint := fmt.Sprintf("%s/v2/tokens/bsc/%s/trades/query", c.baseURL, url.PathEscape(tokenAddr))
	out := make([]Trade, 0, c.defaultLimit)
	cursor := ""

	for pageNum := 0; pageNum < maxPages; pageNum++ {
		var reqBody tradesQueryReq
		reqBody.TimeRange.StartMs = startMs
		reqBody.TimeRange.EndMs = endMs
		reqBody.Page.Limit = c.defaultLimit
		reqBody.Page.Cursor = cursor

		payload, err := json.Marshal(reqBody)
		if err != nil {
			return nil, fmt.Errorf("okx: marshal trades query: %w", err)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return nil, fmt.Errorf("okx: build request: %w", err)
		}
		if c.bearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+c.bearerToken)
		}
		req.Header.Set("User-Agent", userAgent)
		req.Header.Set("X-Priority-Lane", c.priorityLane)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")

		resp, err := c.hc.Do(req)
		if err != nil {
			return nil, fmt.Errorf("okx: trades query page %d: %w", pageNum+1, err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
		resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("okx: read trades page %d: %w", pageNum+1, readErr)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			snippet := strings.TrimSpace(string(body))
			if len(snippet) > 300 {
				snippet = snippet[:300]
			}
			return nil, fmt.Errorf("okx: trades query HTTP %d: %s", resp.StatusCode, snippet)
		}

		var decoded tradesQueryResp
		if err := json.Unmarshal(body, &decoded); err != nil {
			return nil, fmt.Errorf("okx: decode trades page %d: %w", pageNum+1, err)
		}

		for _, it := range decoded.Data.Items {
			out = append(out, Trade{
				EventTimeMs: it.EventTimeMs,
				Wallet:      strings.ToLower(strings.TrimSpace(it.Wallet)),
				Side:        strings.ToLower(strings.TrimSpace(it.Side)),
				ValueUSD:    float64(it.TradeValueUSD),
				PriceUSD:    float64(it.PriceUSD),
				MevFlag:     string(it.MevFlag),
			})
		}

		if !decoded.Data.Page.HasMore || strings.TrimSpace(decoded.Data.Page.NextCursor) == "" {
			break
		}
		cursor = decoded.Data.Page.NextCursor
	}
	return out, nil
}

// flexFloat unmarshals JSON numeric or string decimal values (and empty/null -> 0).
type flexFloat float64

func (f *flexFloat) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" || s == `""` {
		*f = 0
		return nil
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		unquoted, err := strconv.Unquote(s)
		if err != nil {
			return err
		}
		unquoted = strings.TrimSpace(unquoted)
		if unquoted == "" {
			*f = 0
			return nil
		}
		v, err := strconv.ParseFloat(unquoted, 64)
		if err != nil {
			return err
		}
		*f = flexFloat(v)
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return err
	}
	*f = flexFloat(v)
	return nil
}

// flexString unmarshals string, bool, number, or null into a string.
type flexString string

func (s *flexString) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" {
		*s = ""
		return nil
	}
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		unquoted, err := strconv.Unquote(raw)
		if err != nil {
			return err
		}
		*s = flexString(unquoted)
		return nil
	}
	*s = flexString(raw)
	return nil
}
