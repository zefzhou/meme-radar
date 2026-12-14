package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	Track1OldInner   = "track1_old_inner"
	Track2OldRevival = "track2_old_revival"
	Track3Mid2472h   = "track3_mid_24_72h"
	Track4FreshPVP   = "track4_fresh_pvp"
)

// Config holds the runtime configuration for meme-radar.
type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Timescale TimescaleConfig `yaml:"timescale"`
	Redis     RedisConfig     `yaml:"redis"`
	Algo      AlgoConfig      `yaml:"algo"`
	OKX       OKXConfig       `yaml:"okx"`
	Alert     AlertConfig     `yaml:"alert"`
	Radar     RadarConfig     `yaml:"radar"`
}

type ServerConfig struct {
	ListenAddr      string `yaml:"listen_addr"`
	Version         string `yaml:"version"`
	ReadTimeoutSec  int    `yaml:"read_timeout_sec"`
	WriteTimeoutSec int    `yaml:"write_timeout_sec"`
	GracefulStopSec int    `yaml:"graceful_stop_sec"`
}

type TimescaleConfig struct {
	DSN      string `yaml:"dsn"`
	MaxConns int32  `yaml:"max_conns"`
}

type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type AlgoConfig struct {
	BaseURL    string `yaml:"base_url"`
	TimeoutSec int    `yaml:"timeout_sec"`
}

type OKXConfig struct {
	BaseURL      string `yaml:"base_url"`
	BearerToken  string `yaml:"bearer_token"`
	PriorityLane string `yaml:"priority_lane"`
	MaxPages     int    `yaml:"max_pages"`
	PageLimit    int    `yaml:"page_limit"`
	TimeoutSec   int    `yaml:"timeout_sec"`
}

type AlertConfig struct {
	FeishuWebhookURL string `yaml:"feishu_webhook_url"`
	FeishuSecret     string `yaml:"feishu_secret"`
	TimeoutSec       int    `yaml:"timeout_sec"`
}

type TrackConfig struct {
	PushEnabled        bool `yaml:"push_enabled" json:"push_enabled"`
	CooldownSec        int  `yaml:"cooldown_sec" json:"cooldown_sec"`
	GlobalCapCount     int  `yaml:"global_cap_count,omitempty" json:"global_cap_count,omitempty"`
	GlobalCapWindowSec int  `yaml:"global_cap_window_sec,omitempty" json:"global_cap_window_sec,omitempty"`
}

type TracksConfig struct {
	Track1 TrackConfig `yaml:"track1_old_inner"`
	Track2 TrackConfig `yaml:"track2_old_revival"`
	Track3 TrackConfig `yaml:"track3_mid_24_72h"`
	Track4 TrackConfig `yaml:"track4_fresh_pvp"`
}

type RadarConfig struct {
	EnablePoll            bool         `yaml:"enable_poll"`
	EnableOutcomeBackfill bool         `yaml:"enable_outcome_backfill"`
	PollIntervalSec       int          `yaml:"poll_interval_sec"`
	BackfillIntervalSec   int          `yaml:"backfill_interval_sec"`
	ActiveLookbackHours   int          `yaml:"active_lookback_hours"`
	ActiveTokenLimit      int          `yaml:"active_token_limit"`
	DetectBatchSize       int          `yaml:"detect_batch_size"`
	KnownOpWallets        []string     `yaml:"known_op_wallets"`
	Tracks                TracksConfig `yaml:"tracks"`
}

// TrackDescriptor summarizes a track's active configuration for API responses.
type TrackDescriptor struct {
	Track              string `json:"track"`
	DisplayName        string `json:"display_name"`
	PushEnabled        bool   `json:"push_enabled"`
	CooldownSec        int    `json:"cooldown_sec"`
	GlobalCapCount     int    `json:"global_cap_count,omitempty"`
	GlobalCapWindowSec int    `json:"global_cap_window_sec,omitempty"`
}

// Default returns a Config populated with safe, matrix-standard defaults and zero secrets.
func Default() Config {
	return Config{
		Server: ServerConfig{
			ListenAddr:      ":8082",
			Version:         "0.1.0",
			ReadTimeoutSec:  15,
			WriteTimeoutSec: 30,
			GracefulStopSec: 15,
		},
		Timescale: TimescaleConfig{
			MaxConns: 8,
		},
		Redis: RedisConfig{
			Addr: "meme-redis:6379",
		},
		Algo: AlgoConfig{
			BaseURL:    "http://meme-algo:8090",
			TimeoutSec: 20,
		},
		OKX: OKXConfig{
			BaseURL:      "https://okx-api.chainvoy.fun",
			PriorityLane: "P2",
			MaxPages:     3,
			PageLimit:    100,
			TimeoutSec:   15,
		},
		Alert: AlertConfig{
			TimeoutSec: 10,
		},
		Radar: RadarConfig{
			EnablePoll:            false,
			EnableOutcomeBackfill: true,
			PollIntervalSec:       30,
			BackfillIntervalSec:   300,
			ActiveLookbackHours:   1,
			ActiveTokenLimit:      500,
			DetectBatchSize:       100,
			KnownOpWallets:        []string{},
			Tracks: TracksConfig{
				Track1: TrackConfig{
					PushEnabled: true,
					CooldownSec: 7200, // 2h
				},
				Track2: TrackConfig{
					PushEnabled: true,
					CooldownSec: 14400, // 4h
				},
				Track3: TrackConfig{
					PushEnabled: false,
					CooldownSec: 14400, // 4h
				},
				Track4: TrackConfig{
					PushEnabled:        false,
					CooldownSec:        7200, // 2h
					GlobalCapCount:     10,
					GlobalCapWindowSec: 600, // 10m
				},
			},
		},
	}
}

// Load reads an optional YAML configuration file (ignoring os.ErrNotExist) and overlays environment variables.
func Load(path string) (Config, error) {
	cfg := Default()
	if p := strings.TrimSpace(path); p != "" {
		raw, err := os.ReadFile(p)
		if err != nil {
			if !os.IsNotExist(err) {
				return cfg, fmt.Errorf("read config %s: %w", p, err)
			}
		} else if len(raw) > 0 {
			if err := yaml.Unmarshal(raw, &cfg); err != nil {
				return cfg, fmt.Errorf("parse config %s: %w", p, err)
			}
		}
	}
	applyEnv(&cfg)
	applyFallbacks(&cfg)
	return cfg, nil
}

func applyEnv(cfg *Config) {
	envStr := func(key string, dst *string) {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			*dst = v
		}
	}
	envInt := func(key string, dst *int) {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*dst = n
			}
		}
	}
	envInt32 := func(key string, dst *int32) {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			if n, err := strconv.ParseInt(v, 10, 32); err == nil {
				*dst = int32(n)
			}
		}
	}
	envBool := func(key string, dst *bool) {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			if b, err := strconv.ParseBool(v); err == nil {
				*dst = b
			}
		}
	}

	envStr("MEME_RADAR_LISTEN_ADDR", &cfg.Server.ListenAddr)
	envStr("MEME_RADAR_VERSION", &cfg.Server.Version)

	envStr("TIMESCALE_DSN", &cfg.Timescale.DSN)
	envInt32("TIMESCALE_MAX_CONNS", &cfg.Timescale.MaxConns)

	envStr("REDIS_ADDR", &cfg.Redis.Addr)
	envStr("REDIS_PASSWORD", &cfg.Redis.Password)
	envInt("REDIS_DB", &cfg.Redis.DB)

	envStr("ALGO_URL", &cfg.Algo.BaseURL)
	envInt("ALGO_TIMEOUT_SEC", &cfg.Algo.TimeoutSec)

	envStr("OKX_API_URL", &cfg.OKX.BaseURL)
	envStr("OKX_API_TOKEN", &cfg.OKX.BearerToken)
	envStr("OKX_PRIORITY_LANE", &cfg.OKX.PriorityLane)
	envInt("OKX_TRADES_MAX_PAGES", &cfg.OKX.MaxPages)
	envInt("OKX_TIMEOUT_SEC", &cfg.OKX.TimeoutSec)

	envStr("ALERT_FEISHU_WEBHOOK_URL", &cfg.Alert.FeishuWebhookURL)
	envStr("ALERT_FEISHU_SECRET", &cfg.Alert.FeishuSecret)
	envInt("ALERT_TIMEOUT_SEC", &cfg.Alert.TimeoutSec)

	envBool("ENABLE_RADAR_POLL", &cfg.Radar.EnablePoll)
	envBool("ENABLE_OUTCOME_BACKFILL", &cfg.Radar.EnableOutcomeBackfill)
	envInt("RADAR_POLL_INTERVAL_SEC", &cfg.Radar.PollIntervalSec)
	envInt("OUTCOME_BACKFILL_INTERVAL_SEC", &cfg.Radar.BackfillIntervalSec)
	envInt("RADAR_ACTIVE_LOOKBACK_HOURS", &cfg.Radar.ActiveLookbackHours)
	envInt("RADAR_ACTIVE_TOKEN_LIMIT", &cfg.Radar.ActiveTokenLimit)
	envInt("RADAR_DETECT_BATCH_SIZE", &cfg.Radar.DetectBatchSize)

	envBool("PUSH_TRACK1", &cfg.Radar.Tracks.Track1.PushEnabled)
	envBool("PUSH_TRACK2", &cfg.Radar.Tracks.Track2.PushEnabled)
	envBool("PUSH_TRACK3", &cfg.Radar.Tracks.Track3.PushEnabled)
	envBool("PUSH_TRACK4", &cfg.Radar.Tracks.Track4.PushEnabled)

	envInt("TRACK1_COOLDOWN_SEC", &cfg.Radar.Tracks.Track1.CooldownSec)
	envInt("TRACK2_COOLDOWN_SEC", &cfg.Radar.Tracks.Track2.CooldownSec)
	envInt("TRACK3_COOLDOWN_SEC", &cfg.Radar.Tracks.Track3.CooldownSec)
	envInt("TRACK4_COOLDOWN_SEC", &cfg.Radar.Tracks.Track4.CooldownSec)
	envInt("TRACK4_GLOBAL_CAP_COUNT", &cfg.Radar.Tracks.Track4.GlobalCapCount)
	envInt("TRACK4_GLOBAL_CAP_WINDOW_SEC", &cfg.Radar.Tracks.Track4.GlobalCapWindowSec)

	if raw := strings.TrimSpace(os.Getenv("KNOWN_OP_WALLETS")); raw != "" {
		wallets := make([]string, 0, 8)
		for _, item := range strings.Split(raw, ",") {
			if w := strings.ToLower(strings.TrimSpace(item)); w != "" {
				wallets = append(wallets, w)
			}
		}
		cfg.Radar.KnownOpWallets = wallets
	}
}

func applyFallbacks(cfg *Config) {
	def := Default()
	if cfg.Server.ListenAddr == "" {
		cfg.Server.ListenAddr = def.Server.ListenAddr
	}
	if cfg.Server.Version == "" {
		cfg.Server.Version = def.Server.Version
	}
	if cfg.Server.ReadTimeoutSec <= 0 {
		cfg.Server.ReadTimeoutSec = def.Server.ReadTimeoutSec
	}
	if cfg.Server.WriteTimeoutSec <= 0 {
		cfg.Server.WriteTimeoutSec = def.Server.WriteTimeoutSec
	}
	if cfg.Server.GracefulStopSec <= 0 {
		cfg.Server.GracefulStopSec = def.Server.GracefulStopSec
	}
	if cfg.Timescale.MaxConns <= 0 {
		cfg.Timescale.MaxConns = def.Timescale.MaxConns
	}
	if cfg.Algo.BaseURL == "" {
		cfg.Algo.BaseURL = def.Algo.BaseURL
	}
	if cfg.Algo.TimeoutSec <= 0 {
		cfg.Algo.TimeoutSec = def.Algo.TimeoutSec
	}
	if cfg.OKX.BaseURL == "" {
		cfg.OKX.BaseURL = def.OKX.BaseURL
	}
	if cfg.OKX.PriorityLane == "" {
		cfg.OKX.PriorityLane = def.OKX.PriorityLane
	}
	if cfg.OKX.MaxPages <= 0 {
		cfg.OKX.MaxPages = def.OKX.MaxPages
	}
	if cfg.OKX.PageLimit <= 0 || cfg.OKX.PageLimit > 100 {
		cfg.OKX.PageLimit = def.OKX.PageLimit
	}
	if cfg.OKX.TimeoutSec <= 0 {
		cfg.OKX.TimeoutSec = def.OKX.TimeoutSec
	}
	if cfg.Alert.TimeoutSec <= 0 {
		cfg.Alert.TimeoutSec = def.Alert.TimeoutSec
	}
	if cfg.Radar.PollIntervalSec <= 0 {
		cfg.Radar.PollIntervalSec = def.Radar.PollIntervalSec
	}
	if cfg.Radar.BackfillIntervalSec <= 0 {
		cfg.Radar.BackfillIntervalSec = def.Radar.BackfillIntervalSec
	}
	if cfg.Radar.ActiveLookbackHours <= 0 {
		cfg.Radar.ActiveLookbackHours = def.Radar.ActiveLookbackHours
	}
	if cfg.Radar.ActiveTokenLimit <= 0 {
		cfg.Radar.ActiveTokenLimit = def.Radar.ActiveTokenLimit
	}
	if cfg.Radar.DetectBatchSize <= 0 {
		cfg.Radar.DetectBatchSize = def.Radar.DetectBatchSize
	}
	if cfg.Radar.Tracks.Track1.CooldownSec <= 0 {
		cfg.Radar.Tracks.Track1.CooldownSec = def.Radar.Tracks.Track1.CooldownSec
	}
	if cfg.Radar.Tracks.Track2.CooldownSec <= 0 {
		cfg.Radar.Tracks.Track2.CooldownSec = def.Radar.Tracks.Track2.CooldownSec
	}
	if cfg.Radar.Tracks.Track3.CooldownSec <= 0 {
		cfg.Radar.Tracks.Track3.CooldownSec = def.Radar.Tracks.Track3.CooldownSec
	}
	if cfg.Radar.Tracks.Track4.CooldownSec <= 0 {
		cfg.Radar.Tracks.Track4.CooldownSec = def.Radar.Tracks.Track4.CooldownSec
	}
	if cfg.Radar.Tracks.Track4.GlobalCapCount <= 0 {
		cfg.Radar.Tracks.Track4.GlobalCapCount = def.Radar.Tracks.Track4.GlobalCapCount
	}
	if cfg.Radar.Tracks.Track4.GlobalCapWindowSec <= 0 {
		cfg.Radar.Tracks.Track4.GlobalCapWindowSec = def.Radar.Tracks.Track4.GlobalCapWindowSec
	}
	if cfg.Radar.KnownOpWallets == nil {
		cfg.Radar.KnownOpWallets = []string{}
	}
}

// NormalizeTrack maps shorthand or canonical track names to the canonical DB track key.
func NormalizeTrack(track string) string {
	switch strings.ToLower(strings.TrimSpace(track)) {
	case "track1", "track_1", "1", Track1OldInner:
		return Track1OldInner
	case "track2", "track_2", "2", Track2OldRevival:
		return Track2OldRevival
	case "track3", "track_3", "3", Track3Mid2472h:
		return Track3Mid2472h
	case "track4", "track_4", "4", Track4FreshPVP:
		return Track4FreshPVP
	default:
		return strings.ToLower(strings.TrimSpace(track))
	}
}

func (c RadarConfig) PollInterval() time.Duration {
	return time.Duration(c.PollIntervalSec) * time.Second
}

func (c RadarConfig) BackfillInterval() time.Duration {
	return time.Duration(c.BackfillIntervalSec) * time.Second
}

func (c RadarConfig) TrackSetting(track string) (TrackConfig, bool) {
	switch NormalizeTrack(track) {
	case Track1OldInner:
		return c.Tracks.Track1, true
	case Track2OldRevival:
		return c.Tracks.Track2, true
	case Track3Mid2472h:
		return c.Tracks.Track3, true
	case Track4FreshPVP:
		return c.Tracks.Track4, true
	default:
		return TrackConfig{}, false
	}
}

func (c RadarConfig) TrackPushEnabled(track string) bool {
	tc, ok := c.TrackSetting(track)
	return ok && tc.PushEnabled
}

func (c RadarConfig) TrackCooldown(track string) time.Duration {
	tc, ok := c.TrackSetting(track)
	if !ok || tc.CooldownSec <= 0 {
		return 2 * time.Hour
	}
	return time.Duration(tc.CooldownSec) * time.Second
}

func (c RadarConfig) Track4GlobalCap() (int, time.Duration) {
	cnt := c.Tracks.Track4.GlobalCapCount
	if cnt <= 0 {
		cnt = 10
	}
	win := c.Tracks.Track4.GlobalCapWindowSec
	if win <= 0 {
		win = 600
	}
	return cnt, time.Duration(win) * time.Second
}

func (c RadarConfig) TrackDescriptors() []TrackDescriptor {
	return []TrackDescriptor{
		{
			Track:       Track1OldInner,
			DisplayName: "Track 1: Old Inner",
			PushEnabled: c.Tracks.Track1.PushEnabled,
			CooldownSec: c.Tracks.Track1.CooldownSec,
		},
		{
			Track:       Track2OldRevival,
			DisplayName: "Track 2: Old Revival",
			PushEnabled: c.Tracks.Track2.PushEnabled,
			CooldownSec: c.Tracks.Track2.CooldownSec,
		},
		{
			Track:       Track3Mid2472h,
			DisplayName: "Track 3: Mid 24-72h",
			PushEnabled: c.Tracks.Track3.PushEnabled,
			CooldownSec: c.Tracks.Track3.CooldownSec,
		},
		{
			Track:              Track4FreshPVP,
			DisplayName:        "Track 4: Fresh PVP",
			PushEnabled:        c.Tracks.Track4.PushEnabled,
			CooldownSec:        c.Tracks.Track4.CooldownSec,
			GlobalCapCount:     c.Tracks.Track4.GlobalCapCount,
			GlobalCapWindowSec: c.Tracks.Track4.GlobalCapWindowSec,
		},
	}
}

func (c AlgoConfig) Timeout() time.Duration {
	return time.Duration(c.TimeoutSec) * time.Second
}

func (c OKXConfig) Timeout() time.Duration {
	return time.Duration(c.TimeoutSec) * time.Second
}

func (c AlertConfig) Timeout() time.Duration {
	return time.Duration(c.TimeoutSec) * time.Second
}
