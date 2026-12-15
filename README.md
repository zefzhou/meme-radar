# meme-radar

> **STATUS: FROZEN / OFFLINE ARCHIVE ONLY**
>
> 本仓库已全面冻结归档，**停止一切实盘轮询、效果回填与直连飞书告警**。
>
> - **解耦说明**：本阶段与代币发现路径彻底解耦，消除运维负担与告警噪音；代币发现路径留待单币分析做到极致后再独立重新评估。
> - **数据源纪律**：**`debot-api` 已彻底弃用**，未来任何研究仅认 `okx-api` 与自有已清洗账本。
> - **安全关闭态**：
>   - `docker-compose.yml` 已将 `server` 移入 `profiles: ["offline-archive"]`，默认 `docker compose up` **不会启动任何实盘进程**；
>   - `configs/meme-radar.example.yaml`、`.env.example` 与 `docker-compose.yml` 默认值均已固定为 `ENABLE_RADAR_POLL=false`、`ENABLE_OUTCOME_BACKFILL=false`、`PUSH_TRACK1..4=false`，确保零实盘轮询与零飞书直推。

---

Matrix-compliant Go 1.23 radar orchestrator service for BSC meme token detection, 4h OKX attribution drilldown, unbiased +4h/+24h outcome backfilling, and Feishu alerting (archived).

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

## Track Configuration (Frozen Archive Example Defaults)

| Track | Example Push Flag | Per-Token Cooldown | Global Cap |
|-------|------------------|--------------------|------------|
| `track1_old_inner` | `false` (`PUSH_TRACK1`) | 2h (`7200s`) | — |
| `track2_old_revival` | `false` (`PUSH_TRACK2`) | 4h (`14400s`) | — |
| `track3_mid_24_72h` | `false` (`PUSH_TRACK3`) | 4h (`14400s`) | — |
| `track4_fresh_pvp` | `false` (`PUSH_TRACK4`) | 2h (`7200s`) | 10 triggers / 10m |

Feishu pushes are disabled across all tracks in the frozen archive configuration and are always suppressed for attribution labels `wash_churn`, `retail_fomo`, and `thin_inactive`.

## Development

```bash
make vet
make test
make build
```

## Configuration

Copy `.env.example` to `.env` and `configs/meme-radar.example.yaml` to `configs/meme-radar.yaml`. `TIMESCALE_DSN` is required; in the frozen archive configuration, `ENABLE_RADAR_POLL=false`, `ENABLE_OUTCOME_BACKFILL=false`, and `PUSH_TRACK1..4=false` are all disabled by default, and `docker-compose.yml` requires `--profile offline-archive` to start.
