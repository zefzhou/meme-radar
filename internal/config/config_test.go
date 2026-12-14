package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultAndLoadEnvOverrides(t *testing.T) {
	t.Setenv("MEME_RADAR_LISTEN_ADDR", ":9082")
	t.Setenv("TIMESCALE_DSN", "postgres://user:pass@localhost:5432/radar")
	t.Setenv("REDIS_ADDR", "redis.internal:6379")
	t.Setenv("ALGO_URL", "http://algo.internal:8090")
	t.Setenv("OKX_API_URL", "https://okx.example.com")
	t.Setenv("OKX_API_TOKEN", "secret-token")
	t.Setenv("ALERT_FEISHU_WEBHOOK_URL", "https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	t.Setenv("ALERT_FEISHU_SECRET", "feishu-sec")
	t.Setenv("ENABLE_RADAR_POLL", "true")
	t.Setenv("ENABLE_OUTCOME_BACKFILL", "false")
	t.Setenv("PUSH_TRACK1", "false")
	t.Setenv("PUSH_TRACK2", "true")
	t.Setenv("PUSH_TRACK3", "true")
	t.Setenv("PUSH_TRACK4", "true")
	t.Setenv("KNOWN_OP_WALLETS", "0xAAA, 0xbbb ")

	// Non-existent optional YAML path should still load defaults + env cleanly.
	cfg, err := Load(filepath.Join(t.TempDir(), "missing.yaml"))
	if err != nil {
		t.Fatalf("Load missing optional yaml returned error: %v", err)
	}

	if cfg.Server.ListenAddr != ":9082" {
		t.Fatalf("ListenAddr = %q, want :9082", cfg.Server.ListenAddr)
	}
	if cfg.Timescale.DSN != "postgres://user:pass@localhost:5432/radar" {
		t.Fatalf("Timescale.DSN = %q", cfg.Timescale.DSN)
	}
	if cfg.Redis.Addr != "redis.internal:6379" {
		t.Fatalf("Redis.Addr = %q", cfg.Redis.Addr)
	}
	if cfg.Algo.BaseURL != "http://algo.internal:8090" {
		t.Fatalf("Algo.BaseURL = %q", cfg.Algo.BaseURL)
	}
	if cfg.OKX.BearerToken != "secret-token" {
		t.Fatalf("OKX.BearerToken = %q", cfg.OKX.BearerToken)
	}
	if cfg.Alert.FeishuWebhookURL == "" || cfg.Alert.FeishuSecret != "feishu-sec" {
		t.Fatalf("unexpected alert config: %+v", cfg.Alert)
	}
	if !cfg.Radar.EnablePoll || cfg.Radar.EnableOutcomeBackfill {
		t.Fatalf("unexpected enable flags: poll=%v backfill=%v", cfg.Radar.EnablePoll, cfg.Radar.EnableOutcomeBackfill)
	}
	if cfg.Radar.TrackPushEnabled("track1") {
		t.Fatalf("expected track1 push disabled via env")
	}
	if !cfg.Radar.TrackPushEnabled("track2") || !cfg.Radar.TrackPushEnabled("track3") || !cfg.Radar.TrackPushEnabled("track4") {
		t.Fatalf("expected track2/3/4 push enabled via env")
	}
	if len(cfg.Radar.KnownOpWallets) != 2 || cfg.Radar.KnownOpWallets[0] != "0xaaa" || cfg.Radar.KnownOpWallets[1] != "0xbbb" {
		t.Fatalf("unexpected KnownOpWallets: %+v", cfg.Radar.KnownOpWallets)
	}
}

func TestDefaultsAndYAML(t *testing.T) {
	def := Default()
	if def.Radar.PollInterval() != 30*time.Second {
		t.Fatalf("default PollInterval = %v, want 30s", def.Radar.PollInterval())
	}
	if def.Radar.BackfillInterval() != 5*time.Minute {
		t.Fatalf("default BackfillInterval = %v, want 5m", def.Radar.BackfillInterval())
	}
	if def.Radar.EnablePoll {
		t.Fatalf("default EnablePoll should be false")
	}
	if !def.Radar.EnableOutcomeBackfill {
		t.Fatalf("default EnableOutcomeBackfill should be true")
	}
	if def.Radar.TrackCooldown(Track1OldInner) != 2*time.Hour {
		t.Fatalf("Track1 cooldown = %v, want 2h", def.Radar.TrackCooldown(Track1OldInner))
	}
	if def.Radar.TrackCooldown(Track2OldRevival) != 4*time.Hour {
		t.Fatalf("Track2 cooldown = %v, want 4h", def.Radar.TrackCooldown(Track2OldRevival))
	}
	if def.Radar.TrackCooldown(Track3Mid2472h) != 4*time.Hour {
		t.Fatalf("Track3 cooldown = %v, want 4h", def.Radar.TrackCooldown(Track3Mid2472h))
	}
	if def.Radar.TrackCooldown(Track4FreshPVP) != 2*time.Hour {
		t.Fatalf("Track4 cooldown = %v, want 2h", def.Radar.TrackCooldown(Track4FreshPVP))
	}
	capCnt, capWin := def.Radar.Track4GlobalCap()
	if capCnt != 10 || capWin != 10*time.Minute {
		t.Fatalf("Track4 global cap = (%d, %v), want (10, 10m)", capCnt, capWin)
	}

	yml := `
server:
  listen_addr: ":8099"
radar:
  poll_interval_sec: 45
  tracks:
    track2_old_revival:
      push_enabled: false
      cooldown_sec: 10800
`
	p := filepath.Join(t.TempDir(), "radar.yaml")
	if err := os.WriteFile(p, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("Load YAML: %v", err)
	}
	if cfg.Server.ListenAddr != ":8099" {
		t.Fatalf("ListenAddr = %q, want :8099", cfg.Server.ListenAddr)
	}
	if cfg.Radar.PollInterval() != 45*time.Second {
		t.Fatalf("PollInterval = %v, want 45s", cfg.Radar.PollInterval())
	}
	// Untouched track defaults must remain intact.
	if !cfg.Radar.TrackPushEnabled(Track1OldInner) {
		t.Fatalf("Track1 push should preserve default true")
	}
	if cfg.Radar.TrackPushEnabled(Track2OldRevival) {
		t.Fatalf("Track2 push should be false from YAML")
	}
	if cfg.Radar.TrackCooldown(Track2OldRevival) != 3*time.Hour {
		t.Fatalf("Track2 cooldown = %v, want 3h", cfg.Radar.TrackCooldown(Track2OldRevival))
	}
}
