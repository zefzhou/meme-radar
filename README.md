# meme-radar

Matrix-compliant Go 1.23 radar orchestrator service for BSC meme token detection, 4h OKX attribution drilldown, unbiased +4h/+24h outcome backfilling, and Feishu alerting.

## Architecture

- **Storage**: Connects to shared TimescaleDB (`token_meta`, `token_bars_1m`, `token_bars_1h`, `radar_events`) and optional shared Redis (`meme-redis:6379`) over the external Docker network `meme-internal`.
- **Detection & Attribution**: Batches active tokens from TimescaleDB to `meme-algo` (`POST /v1/radar/detect-batch`), enforces per-track cooldowns & Track 4 global rate cap, queries 1-3 pages of 4h trades from OKX gateway (`POST /v2/tokens/bsc/{addr}/trades/query`, `X-Priority-Lane: P2`), runs `meme-algo` drilldown (`POST /v1/attribution/drilldown`), persists `radar_events` idempotently (`run_mode="live"`), and delivers Feishu interactive cards when push is enabled and the attribution label is actionable.
- **Outcome Backfill**: Periodically computes unbiased +4h and +24h `ret`, `mfe`, and `mdd` directly from local `token_bars_1m` / `token_bars_1h`.

## HTTP Endpoints (`:8082`)

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/healthz` | Liveness/readiness check (TimescaleDB ping, Redis status, worker state) |
| `GET` | `/v1/radar/events` | Query `radar_events` (`run_mode`, `track`, `attr_label`, `token`, `from_ms`, `limit`) |
| `GET` | `/v1/radar/scorecard` | Aggregated scorecard by `(track, attr_label)` (`run_mode`, `days`) |
| `GET` | `/v1/radar/tracks` | Active 4-track configuration, push flags, cooldowns, and blocked labels |

## Track Defaults

| Track | Push Default | Per-Token Cooldown | Global Cap |
|-------|-------------|--------------------|------------|
| `track1_old_inner` | `true` (`PUSH_TRACK1`) | 2h (`7200s`) | — |
| `track2_old_revival` | `true` (`PUSH_TRACK2`) | 4h (`14400s`) | — |
| `track3_mid_24_72h` | `false` (`PUSH_TRACK3`) | 4h (`14400s`) | — |
| `track4_fresh_pvp` | `false` (`PUSH_TRACK4`) | 2h (`7200s`) | 10 triggers / 10m |

Feishu pushes are always suppressed for attribution labels `wash_churn`, `retail_fomo`, and `thin_inactive`.

## Development

```bash
make vet
make test
make build
```

## Configuration

Copy `.env.example` to `.env` and `configs/meme-radar.example.yaml` to `configs/meme-radar.yaml`. `TIMESCALE_DSN` is required; background polling defaults to `ENABLE_RADAR_POLL=false` and outcome backfilling defaults to `ENABLE_OUTCOME_BACKFILL=true`.
