# Facts

Measured or checked values the code and README rely on. Each line says when and how it was checked.

## AWS

| Fact | Value | Checked |
|---|---|---|
| AWS CLI | 2.43.2, installed in `~/.local/aws-cli` (PGP signature of the zip verified, key `FB5D B77F D5C1 18B8 0511 ADA8 A631 0ACC 4672 475C`) | 2026-12-04 |
| `aws login` | needs AWS CLI ≥ 2.32.0; `--remote` prints a URL and asks for the code (for SSH hosts) | 2026-12-04, `aws login help` |
| Terraform | 1.17.3, `~/.local/bin/terraform` (`SHA256SUMS` signature verified with HashiCorp key `C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`, zip checksum OK) | 2026-12-04 |
| Account plan | AWS Free plan (new account, credits, 6 months; joining AWS Organizations would switch it to Paid) | 2026-12-04 |
| RDS PostgreSQL | default engine version 18.3 (`describe-db-engine-versions --default-only`); `db.t4g.micro`, gp3, encrypted, backup retention 1 day: created in 7 min 42 s; `LatestRestorableTime` present (PITR works) | 2026-12-04, throwaway probe |
| RDS Multi-AZ | allowed on the Free plan: single-AZ → Multi-AZ modify took 9 min 31 s | 2026-12-04, throwaway probe |
| EC2 `t4g.large` | refused on the Free plan: `InvalidParameterCombination: The specified instance type is not eligible for Free Tier` | 2026-12-04 |
| EC2 instance type | `m7i-flex.large` (2 vCPU, 8 GiB, x86_64) is Free-tier eligible and launched in 13 s; chosen for the stack | 2026-12-04 |
| Free-tier eligible types (eu-central-1) | c7i-flex.large, m7i-flex.large, t3.micro, t3.small, t4g.micro, t4g.small, t8i.micro, t8i.small, t9g.micro, t9g.small | 2026-12-04, `describe-instance-types --filters Name=free-tier-eligible,Values=true` |
| Teardown | probe destroyed (RDS 3 min 22 s); `make aws-check` → 0 resources left; the RDS-managed master secret was removed with the instance | 2026-12-04 |

<!-- probe:start -->
## Base and HyperSync (written by `make probe`)

| Fact | Value | Checked |
|---|---|---|
| HyperSync page (all USDC transfers, from finalized−2000) | 8108 logs, 465 blocks covered (`next_block` − `from_block`), 17.44 transfers/block | 2026-12-04 |
| Log fields received | address, block_hash, block_number, data, log_index, topic0, topic1, topic2, transaction_hash | 2026-12-04 |
| Block fields received | hash, number, timestamp | 2026-12-04 |
| Page with no logs (blocks 1000–1100) | `next_block` = 1100, `data` chunks = 0, `archive_height` = 65920087 | 2026-12-04 |
| Traffic per page | 445,488 bytes on the wire (gzip), 4,725,235 bytes JSON | 2026-12-04 |
| Traffic per log | 55 bytes on the wire | 2026-12-04 |
| USDC transfers per day (estimate) | 7,547,659 (17.44/block × 5.01 blocks/s) | 2026-12-04 |
| Live traffic estimate | 0.41 GB/day, 0.038 Mbit/s on average | 2026-12-04 |
| safe / finalized lag | safe median 36 s (11–77 s), finalized median 1,062 s (852–1,262 s), 5.01 blocks/s; 60 samples over one hour, 0 errors | 2026-11-28 |
| ClickHouse LTS image (newest .3/.8 line) | `clickhouse/clickhouse-server:26.8.54.12` | 2026-12-04 |
| Kafka image (newest release) | `apache/kafka:4.4.0` | 2026-12-04 |
| Fixture | `tests/fixtures/hypersync_usdc.json`: blocks 65555621–65555640, 256 logs, a mint or burn at block 65555631 | 2026-12-04 |
<!-- probe:end -->

## HyperSync endpoints (checked by hand)

| Fact | Value | Checked |
|---|---|---|
| Archive height | `GET /height` (same host as `/query`, bearer token) answers `{"height": N}` | 2026-12-04 |
| One block's hash | `from_block = n`, `to_block = n + 1`, `include_all_blocks: true`, block fields `number, hash`: the header comes back even for a block with no USDC logs (block 1000); its hash equals `eth_getBlockByNumber(1000)` from the RPC | 2026-12-04 |

## Local stack (measured by `make test-integration`)

| Fact | Value | Checked |
|---|---|---|
| Kafka → ClickHouse (message produced → row in `transfers`) | 1.43–1.45 s with `kafka_flush_interval_ms = 1000` | 2026-12-04 |
| ClickHouse Kafka consumers after a ClickHouse restart | no partition for 35–45 s: the broker keeps the old group members until their session times out (librdkafka default 45 s); messages wait in Kafka, none lost | 2026-12-04 |
| Memory at rest after the tests | ClickHouse 234 MiB of 2 GiB, Kafka 435 MiB of 1 GiB | 2026-12-04 |

## Live flow (measured by a 30-minute `run`)

`python -m usdc_stream.cli run` from a first start, 2026-12-04 13:20:52–13:50:52 UTC, `POLL_SECONDS=10`, `MAX_MBPS=0`; stopped with SIGTERM.

| Fact | Value | Checked |
|---|---|---|
| First safe transfer in ClickHouse | 4.3 s after start (`live_start` = 66000272) | 2026-12-04 |
| First finalized transfer in ClickHouse | 960 s after start | 2026-12-04 |
| After 30 minutes | `wm_safe` 66009148, `wm_finalized` 66004994; 62,249 finalized rows in [66000272, 66004994], 48,772 safe rows above; safe rows below `wm_finalized + 1`: **0** | 2026-12-04 |
| Chain rate | 8,877 blocks in 30 min (4.93 blocks/s), 12.5 USDC transfers per block, 111,021 transfers ≈ 5.3 million per day | 2026-12-04 |
| HyperSync traffic (`fetch_stats`) | 69 safe pages 7.29 MB, 7 finalized pages 3.99 MB; 11.28 MB in all = 22.6 MB/hour (≈ 0.54 GB/day); 0.050 Mbit/s on average, 0.306 Mbit/s in the busiest minute | 2026-12-04 |
| Kafka → ClickHouse (`observed_at` → `inserted_at`, safe transfers) | p50 1.03 s, p95 1.38 s, max 1.44 s | 2026-12-04 |
| Reorgs | none in 30 minutes: 0 deletions, 0 orphaned blocks | 2026-12-04 |
| Stop | SIGTERM → "stopped after a finished tick" in under 1 s | 2026-12-04 |
| Errors | 0 warnings: no 429, no failed tick | 2026-12-04 |

## Backfill (measured by the `backfill` command)

`python -m usdc_stream.cli backfill --from-block 65840272`, 2026-12-04 14:09:31–14:23:42 UTC, up to `live_start` = 66000272 (160,000 blocks ≈ 9 hours of chain), `MAX_MBPS=0`.

| Fact | Value | Checked |
|---|---|---|
| Rows | 2,266,213 transfers (3,224 mints, 2,755 burns), 14.2 per block; 152,312 blocks with transfers; all `finalized` in ClickHouse, equal to the count sent | 2026-12-04 |
| Duration and rate | 851 s, 2,664 rows/s; 194 HyperSync pages (~11,700 transfers and ~825 blocks per page, ~4.4 s per page with the 3 s pause) | 2026-12-04 |
| Traffic (`fetch_stats`, `kind = 'backfill'`) | 134.4 MB on the wire, 1.26 Mbit/s on average, 1.59 Mbit/s in the busiest minute | 2026-12-04 |
| Kafka → ClickHouse during the backfill | p50 0.96 s, p99 1.48 s, max 1.53 s: ClickHouse kept up | 2026-12-04 |
| Coverage | backfill [65840272, 66000272) + live flow [66000272, 66004995) = continuous; `covered(65840272, wm_finalized + 1)` true, one block more false | 2026-12-04 |
| Memory and disk afterwards | ClickHouse 401 MiB of 2 GiB, Kafka 583 MiB of 1 GiB; volumes: Kafka 1.45 GB, ClickHouse 0.97 GB | 2026-12-04 |

## Report (measured by `make report`)

`make report` on 2026-12-04 after the live run and the backfill; the same output from the image (`docker compose --profile app run --rm ingester report`).

| Fact | Value | Checked |
|---|---|---|
| Supply reconciliation | blocks (65840271, 66004994]: the whole gap-free span (backfill + live flow), 164,723 blocks ≈ 9.3 hours; `totalSupply()` 4,226,189,623.779319 → 4,166,747,556.646189 USDC, change **−59,442,067.133130**; mints − burns in ClickHouse **−59,442,067.133130**; **diff 0** | 2026-12-04 |
| Balance completeness (5 largest addresses by volume, same blocks) | `balanceOf()` change = in − out for all five, **diff 0**: 0xbbbb…effcb −24,550,664.253282 USDC, 0xe703…bd3c +528,347.308071 USDC, three pass-through addresses with in = out (change 0; a missed transfer of a pair would show as a diff) | 2026-12-04 |
| Block → ClickHouse latency (`latency.sql`, live flow only, exact quantiles) | safe: p50 45.7 s, p95 148.5 s, max 165.1 s (111,021 rows); finalized: p50 988.9 s (16.5 min), p95 1,172.7 s, max 1,199.7 s (62,249 rows); the Kafka → ClickHouse part: p50 1.03 s (safe), 0.69 s (finalized) | 2026-12-04 |
| Consumer lag (`consumer_lag.sql`) | 0 on both topics: committed = end offset (`base.usdc.transfers` 2,439,483, `base.blocks` 164,897) | 2026-12-04 |
| Corrections (`corrections.sql`) | 0 deleted transfers, 0 orphaned blocks | 2026-12-04 |
| Net issuance, last 24 h held (`net_issuance_24h.sql`) | window 2026-12-03 13:50 → 2026-12-04 13:50 UTC, data from 04:27 UTC (the backfill reaches back ~9 h): 3,387 mints, 2,998 burns, net −59,329,439.93 USDC; 48,772 rows still safe | 2026-12-04 |
| Largest transfers (`top_transfers.sql`) | the top 10 are five transactions, each moving 291–300 million USDC from one address and back to it in the same transaction (a flash-loan pattern) | 2026-12-04 |
| Same span on Dune (`sql/dune/span_check.sql`, `erc20_base.evt_transfer`) | 2,266,213 transfers in [65840272, 66000272) and 62,249 in [66000272, 66004994]; 3,224 mints and 2,755 burns in the backfill; mints − burns −59,442,067.133130 USDC; in − out 0xbbbbbbbbbb9cc5e90e3b3af64bdaf62c37eeffcb −24,550,664.253282, 0xe7030be388b8e247abe0c9fa876673e83fbcbd3c +528,347.308071, and 0 for the three pass-through addresses (0x8948…4f96, 0x5ac9…ebc5, 0x5767…81e8): every figure equal to ClickHouse | 2026-12-08 |

## Choices made from these facts

| Choice | Value | Why |
|---|---|---|
| `MAX_MBPS` on the build machine | `0` (no extra cap) | pacing already caps HyperSync: ≤ ~450 KB per page every 3 s ≈ 1.2 Mbit/s; the live flow measured 0.05 Mbit/s on average, 0.31 Mbit/s in its busiest minute |
| Backfill size | 2–5 million rows ≈ 9–23 hours of history; ~30–50 million ≈ 6–9 days, which would take ~3–5 hours at 2,664 rows/s and ~2–3 GB of traffic | ~5.3 million USDC transfers per day on Base (30 minutes of the live flow; one probe page had said 7.5 million); the measured backfill ran at 2,664 rows/s |
| Consumer lag source | librdkafka statistics every 10 s (`clickhouse/config.d/kafka.xml`), read from `system.kafka_consumers.rdkafka_stat` | the Kafka table engine has no per-table statistics setting (26.8 rejects `kafka_statistics_interval_ms`); the server-level `<kafka>` block fills `consumer_lag`, so the lag is plain SQL (Grafana can show it) |
| "Last 24 h" | the 24 h that end at the newest block held, with `data_from` | `now()` would show nothing while the flow is stopped; `data_from` says when less than a day is held |
| Latency quantiles | `quantileExact` | `quantile` samples; two runs over the same events printed different p95 values |
