# base-usdc-stream

Every USDC transfer on Base, streamed through Kafka into ClickHouse, with reorgs corrected at
finality and the result checked against the chain itself.

The ingester reads USDC `Transfer` logs from HyperSync, sends them to Kafka first at the `safe`
head and again at the `finalized` head, and ClickHouse reads both topics with its Kafka table
engine. A row's version is its finality step, so ClickHouse keeps the right row whatever order
the messages arrive in, and the tables can be rebuilt from Kafka alone. A report compares what
ClickHouse holds with the USDC contract: the change in `totalSupply()` against mints − burns,
and the change in `balanceOf()` against in − out for the busiest addresses.

```
 Base RPC   safe/finalized heads, block hashes, totalSupply() and balanceOf() at a block
 HyperSync  USDC Transfer logs, block hashes, archive height
     │
     ▼
 ingester (Python)    run: safe → finalized, every 10 s     backfill: finalized history
     │  JSON, acknowledged by Kafka before any watermark moves
     ▼
 Kafka (KRaft, one broker)    base.usdc.transfers, base.blocks: one partition each, kept forever
     │  ClickHouse Kafka engine → materialized views
     ▼
 ClickHouse   transfers  ReplacingMergeTree(version, is_deleted)    read with FINAL
              blocks     ReplacingMergeTree(version)                read with FINAL
              events     MergeTree: every message as it arrived, never replaced
              watermark, coverage, fetch_stats
     │
     ▼
 make report (supply and balance checks + sql/queries/)      Grafana (read-only user)
```

![The Grafana dashboard on the data below](docs/grafana.png)

## Results

From one run on 2026-12-04: a 30-minute live flow, then a backfill of the 160,000 blocks
(≈ 9 hours) before it. The exact figures belong to that span; what reproduces is the property,
a diff of 0. Every value, with how it was measured, is in [docs/FACTS.md](docs/FACTS.md).

| Check | Result |
|---|---|
| Supply, blocks (65840271, 66004994], 164,723 blocks ≈ 9.3 h | `totalSupply()` change −59,442,067.133130 USDC; mints − burns in ClickHouse −59,442,067.133130; **diff 0** |
| Balances of the 5 addresses with the most volume, same blocks | `balanceOf()` change = in − out for all five, **diff 0** |
| Block → ClickHouse latency, live flow (exact quantiles) | safe p50 45.7 s, p95 148.5 s; finalized p50 988.9 s (16.5 min), p95 1,172.7 s |
| Kafka → ClickHouse | p50 1.03 s, max 1.44 s (flush interval 1 s) |
| Consumer lag after the run | 0 on both topics |
| Corrections | 0 deleted transfers, 0 orphaned blocks |
| Volume | 2,439,483 transfer messages; ≈ 5.3 million USDC transfers a day on Base; live traffic from HyperSync ≈ 0.54 GB a day |
| Backfill | 2,266,213 transfers in 851 s (2,664 rows/s), 134 MB from HyperSync |
| Same span on Dune, a separate index ([sql/dune/span_check.sql](sql/dune/span_check.sql)) | transfers, mints, burns, mints − burns and the five balances equal to ClickHouse, **diff 0** |

## Finality on Base

Base is an OP Stack L2. Its nodes report three heads:

- **unsafe**: the newest blocks from the sequencer, not yet posted to L1. This project never
  reads them.
- **safe**: blocks derived from batch data already posted to L1. The ingester reads up to here.
  Measured lag: a median 36 s (11–77 s).
- **finalized**: blocks derived from L1 data in a finalized L1 block. Rows are made final here.
  Measured lag: a median 1,062 s, ≈ 18 min (852–1,262 s).

(60 samples over one hour on 2026-11-28; 5.0 blocks a second. The block → ClickHouse latency in
the results adds the 10-second poll and the Kafka hop to these.)

A reorg below `safe` would need L1 itself to reorg, so it is rare, but it is the case this design
is built around: everything is first stored as provisional (`safe`) and is corrected, if needed,
when its block becomes `finalized`.

## Versions

**The version is the finality step, and the highest version wins.** ClickHouse's
`ReplacingMergeTree` keeps, per key, the row with the highest version, so the order in which
messages arrive does not matter.

| Step | `transfers.version` | `is_deleted` | `blocks.version` (`status`) |
|---|---|---|---|
| safe | 1 | 0 | 1 (`safe`) |
| deletion / orphaned block | 2 | 1 | 2 (`orphaned`) |
| finalized | 3 | 0 | 3 (`finalized`) |

The key of a transfer is `(block_number, log_index)`; the key of a block is
`(block_number, block_hash)`. An example, as `make reorg-demo` runs it: block 2 was seen at `safe`
on hash A, but the finalized chain has block 2 on hash B with a different log.

| Message | Key | Version | `transfers FINAL` / `blocks FINAL` afterwards |
|---|---|---|---|
| transfer 2/0 on hash A, safe | (2, 0) | 1 | transfer 2/0 (safe) |
| deletion of 2/0 | (2, 0) | 2, `is_deleted = 1` | no row at (2, 0) |
| transfer 2/1 on hash B, finalized | (2, 1) | 3 | transfer 2/1 (finalized) |
| block 2 hash A orphaned, block 2 hash B finalized | (2, A), (2, B) | 2, 3 | 2/A `orphaned`, 2/B `finalized` |

Had the finalized chain kept the same log on hash B, the v3 row would have replaced the deletion
on the same key, because 3 > 2.

## The live flow, tick by tick

The `run` command (`python -m usdc_stream.cli run`) repeats one tick every 10 seconds:

1. Read the `safe` and `finalized` heads from the RPC (they never go back: an answer from a
   lagging node behind a load balancer is ignored) and the archive height from HyperSync.
2. **Safe ingest** up to `min(safe, archive height)`, page by page: the blocks and transfers of
   each page go to Kafka as v1.
3. **Finalization**, when the finalized head moved past the finalized watermark:
   1. *Cross-check*: the RPC and HyperSync must agree on the hash of the finalized block;
      otherwise nothing is sent.
   2. *Gate*: a safe transfer strictly above that block must already be in ClickHouse (the
      `events` table). Topics have one partition, so everything sent before it has been read too.
      Otherwise wait for the next tick.
   3. Page by page, the keys ClickHouse holds for the range are compared with the finalized
      chain: a deletion (v2) for every stored key whose block hash is gone and `orphaned` (v2) for
      its block, then every finalized row (v3) and every finalized block (v3).
4. **Invariant**: no `safe` row below the finalized watermark. A warning if there is one; the
   30-minute run ended with 0.

SIGTERM or Ctrl-C stops the loop at the end of the current page or tick.

### Watermarks

Four, in the `watermark` table (`backfill_from`, beside `backfill`, only scopes resuming). Each
moves only after Kafka acknowledged every message before it, never on what ClickHouse has read;
that gap is the consumer lag, which the report prints.

| Watermark | Written by | When it moves |
|---|---|---|
| `live_start` | `run`, once | on the very first start: the first block of the live flow; never moves again |
| `safe` | `run` | after each safe page: `min(next_block, to_block) − 1` (the last block the page covered, whether or not it had transfers) |
| `finalized` | `run` | after each finalized page (cross-check and gate passed, deletions and v3 rows acknowledged): the last block of the page |
| `backfill` | `backfill` | after each page: the last block done. `backfill_from` holds the first block of that run; only a run with the same `--from-block` that stopped before its end resumes, any other range is sent whole |

The `coverage` table records each completed backfill range. Covered blocks are those ranges plus
the live flow, `[live_start, finalized]`; the report checks only a gap-free span that ends at the
finalized watermark.

### Backfill

`python -m usdc_stream.cli backfill --from-block N` sends history straight as v3, up to
`live_start` by default. It refuses any block above the finalized watermark, so no reorg can reach what it sends.
A quiet window (below) or a stop ends it cleanly before the next page.

## Reorgs: handled and tested, not observed

No reorg below `safe` happened in the data above (0 deletions, 0 orphaned blocks). The correction
path is proven instead by `make reorg-demo`: it runs the scenario from the example above end to end
through Kafka and ClickHouse, on separate topics (`demo.*`) and a separate database (`demo`), with
the finalization messages computed by the same code as the live flow from what ClickHouse holds.
It needs no HyperSync token and runs in CI. Its output:

```
== after finalization: block 2 is on hash B ==
transfers (FINAL)
  block  log  hash     state      v
      1    0  0xaaaa…  finalized  3
      2    1  0xbbbb…  finalized  3
      3    0  0xaaaa…  finalized  3
blocks (FINAL)
  block  hash     status     v
      1  0xaaaa…  finalized  3
      2  0xaaaa…  orphaned   2
      2  0xbbbb…  finalized  3
      3  0xaaaa…  finalized  3

1 transfer deleted, 3 finalized, orphaned blocks [2]
result: OK
```

### Why not `rollback_guard`

HyperSync's response has an optional `rollback_guard`: the hash of the last block a query scanned
and the parent hash of the first, so a client can compare successive queries and notice a reorg
between them. It is set only when a query starts in recent, not yet final blocks near the tip (in
the recorded test fixture it is `null`). This code does not read it. The correction that counts
is made at `finalized`, where every stored key of the range is compared with the finalized chain
and the finalized block's hash is cross-checked against the RPC. A guard would only allow an
earlier, provisional correction at `safe`, which finalization would then repeat.

## Why Kafka: `make rebuild`

The topics keep every message forever, so ClickHouse can be refilled from Kafka alone:

```
make rebuild DB=demo TOPICS=demo                    # the demo database
make rebuild DB=default TOPICS=base CONFIRM=yes     # the live data
```

It empties `transfers` and `blocks` only, reads both topics again with a new consumer group and
waits until that group reaches the end offsets read right after emptying them. It works because the versions
do not depend on arrival order. `events`, `watermark` and `coverage` are not touched, so the
latency figures stay reproducible. ClickHouse's live consumers keep running meanwhile; rows read
twice collapse under `FINAL`. The test runs it on `demo` and checks that counts and sums are
unchanged.

Stop `run` first: finalization reads `transfers`, so a reorg met while the table is being refilled
would go uncorrected. `rebuild` refuses while `safe` or `finalized` moved in the last 5 minutes;
that is a guard against forgetting, not a lock.

### Repairing a wrong finalized row

v3 is final by construction: no later message with a lower version can replace it. If a bug ever
wrote a wrong v3 row, fix the bug, then send the affected blocks again as v3:

```
uv run python -m usdc_stream.cli backfill --from-block A --to-block B   # B: exclusive, finalized
```

With equal versions, `FINAL` keeps the row inserted last
(`test_resent_finalized_row_replaces_the_earlier_one`). The repair also comes later in the topic,
so a rebuild replays it after the wrong row and keeps it (`test_rebuild_same_counts`). Blocks
that an earlier backfill already sent are sent again in full
(`test_backfill_sends_a_finished_range_again`).

## Reconciliations

`make report` checks the gap-free span `(b1, b2]` that ends at the finalized watermark, with the
contract read at both ends through the RPC:

- **Supply**: `totalSupply(b2) − totalSupply(b1)` = Σ mints − Σ burns in `transfers FINAL`. A
  missed or duplicated mint or burn shows as a diff.
- **Balance completeness**: for the 5 addresses with the most volume in the span (the zero address
  excluded), `balanceOf(b2) − balanceOf(b1)` = Σ in − Σ out. A missed ordinary transfer touching
  them shows as a diff, which the supply check cannot see.

It exits 0 when both match, 1 on a diff, 2 when nothing is finalized and covered yet. Then it
prints the queries in `sql/queries/`: consumer lag, net issuance over the last 24 hours held,
the largest transfers, block → ClickHouse latency, corrections. The Grafana dashboard shows the
same SQL files verbatim (a unit test keeps them equal).

The same span was also checked once against a separate index, Dune's own ingestion of Base
(`erc20_base.evt_transfer`): [sql/dune/span_check.sql](sql/dune/span_check.sql) counts the
transfers, mints and burns and sums in − out for the busiest addresses, and every figure equals
ClickHouse (run on 2026-12-08; figures in [docs/FACTS.md](docs/FACTS.md)). It needs a Dune plan
that can execute queries, so it is not part of `make report`.

## How to reproduce

You need Docker with Compose v2, [uv](https://docs.astral.sh/uv/) and `make`. The containers are
capped at 1 GiB (Kafka) and 2 GiB (ClickHouse).

```
git clone <this repository> base-usdc-stream && cd base-usdc-stream
cp .env.example .env && chmod 600 .env
# two different random passwords for ClickHouse (the default user and the read-only `grafana` user)
sed -i "s/^CLICKHOUSE_PASSWORD=.*/CLICKHOUSE_PASSWORD=$(openssl rand -hex 24)/; \
        s/^CLICKHOUSE_GRAFANA_PASSWORD=.*/CLICKHOUSE_GRAFANA_PASSWORD=$(openssl rand -hex 24)/" .env

make up                 # Kafka and ClickHouse, on 127.0.0.1 only
make topics             # four topics, one partition each, checked
make test               # unit tests
make test-integration   # end to end on the demo database and demo.* topics
make reorg-demo         # the correction path; no HyperSync token needed
```

With a HyperSync token in `.env` (`HYPERSYNC_TOKEN`), the live data:

```
uv run python -m usdc_stream.cli run                        # live flow; Ctrl-C stops it cleanly
uv run python -m usdc_stream.cli backfill --from-block N    # history before the flow began
make report
docker compose --profile monitoring up -d grafana            # http://127.0.0.1:3100
```

A backfill only accepts blocks the live flow has already finalized, so start `run` and wait for
the first finalization (about 16 minutes) first. `make down` stops the containers and keeps the
data volumes.

`infra/aws/` holds Terraform for running the same compose stack on one EC2 instance
(`m7i-flex.large`, eu-central-1), reached through SSM only, with egress limited to HTTPS: a base
stack (state bucket, monthly budget) and a main stack (VPC, instance, artifacts bucket).
`make aws-plan`, `make aws-up`, `make aws-deploy MODE=demo|run` and `make aws-down` drive it;
`aws-down` ends with `make aws-check`, which fails if anything that costs money is left.

## Known limits

- **HyperSync is a third party.** It is the only source of logs. The RPC cross-checks one block
  hash per finalization, not every log; the supply and balance checks are what catch a missing
  transfer, after the fact.
- **`finalized` on an L2 is not L1 withdrawal finality.** It means the block derives from
  finalized L1 data; a withdrawal to L1 still waits for the fault-proof challenge period.
- **Kafka has no authentication.** The broker listens on 127.0.0.1 only, but anyone with a shell
  on the host can produce into the topics, a forged v3 row included.
- **Schema changes reach only a new volume.** ClickHouse runs `clickhouse/init/` on an empty data
  volume only; on existing data, apply a new statement by hand (every `CREATE` in them is
  `IF NOT EXISTS`, so running a whole file again is safe).
- **One Kafka broker** with replication factor 1: no failover. The finalize gate also relies on
  each topic having exactly one partition, which `make topics` checks.
- **The quiet window is off by default.** `QUIET_WINDOW=18:45-20:30` stops `run` ticks and
  backfill pages during those hours, in UTC unless an IANA time zone follows them
  (`18:45-20:30 Asia/Tokyo`); empty means off.
- **Reorg correction is tested, not observed** on live data (above).
- **A wrong v3 row at a key the finalized chain does not have** cannot be replaced by any message:
  it needs a manual delete in ClickHouse, and a rebuild would bring it back.
- **Grafana** is anonymous and read-only, bound to 127.0.0.1. Its ClickHouse user can run any
  `SELECT` on the live database and `system.kafka_consumers`, within 30 s and 512 MiB a query;
  put an authenticating proxy in front before exposing it.
- **Kafka keeps everything**: about 1.45 GB of volume for 2.4 million messages.
