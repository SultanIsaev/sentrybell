# SentryBell

SentryBell is a Go market-alert engine for the Twelve Data backend hackathon. Traders can create rules, run historical
backtests, and follow alerts in the [trader workspace](https://sentrybell.com/ui/). The engine consumes Twelve Data
prices and company news. PostgreSQL stores rules, checkpoints, and committed alerts.

## Run locally

Install Docker with the Compose v2 plugin, then run this from the repository root.

```sh
docker compose up --build --wait
```

Open [the workspace](http://127.0.0.1:8080/ui/), [health](http://127.0.0.1:8080/healthz), or
the [OpenAPI schema](http://127.0.0.1:8080/openapi.yaml). Compose waits for PostgreSQL and SentryBell to report health.
The application port is bound to loopback, and the database is reachable on the Compose network. A named volume keeps
rules and alerts across app and container restarts.

The default stack supports the UI, rule CRUD, and deterministic `/eval/ticks` without an API key. To enable the live
stream, daily backtests, warm-up, fundamentals, and news, copy [.env.example](.env.example) to `.env`, set
`TWELVE_DATA_API_KEY`, and run the same Compose command again. Set `SENTRYBELL_LOCAL_PORT` in `.env` when port 8080 is
occupied. `POSTGRES_PASSWORD` is applied on the first initialization of the local database volume. Keep `.env` out of
Git.

| Task                                                     | Command      |
|----------------------------------------------------------|--------------|
| Start and wait for health                                | `make up`    |
| Verify the UI, API, and a durable crossing without a key | `make smoke` |
| Follow logs                                              | `make logs`  |
| Stop the stack and retain its data                       | `make down`  |

`make smoke` uses Python 3 and sends prices `99`, `101`, and `102` to a temporary `EVAL:` symbol. It checks that
crossing above `100` produces exactly one saved alert. To watch a rule yourself, open the workspace, create a price rule
on an `EVAL:` symbol, and send prices to `/eval/ticks` using the request schema in [OpenAPI](internal/api/openapi.yaml).

### Run the Go process directly

Install Go 1.27 or newer and start PostgreSQL. Pass a DSN for a database whose application role can create the schema.

```sh
export SENTRYBELL_DATABASE_URL='postgres://sentrybell:local-password@127.0.0.1:5432/sentrybell?sslmode=disable'
make run
```

Use your local database credentials in the DSN. `SENTRYBELL_HTTP_ADDR` defaults to `127.0.0.1:8080`.
`TWELVE_DATA_API_KEY` is optional, and `TWELVE_DATA_WS_URL` can point at a compatible test feed. `make build` writes
`dist/sentrybell`.

## Architecture

```mermaid
flowchart LR
    Feed["Twelve Data WebSocket"] --> Shards["Symbol owners"]
    API["Rules and eval API"] --> Catalog["Catalog and eval owner"]
    Catalog --> Shards
    Shards --> Writer["Single durable writer"]
    Catalog --> Writer
    Writer --> DB[("PostgreSQL")]
    Writer --> Delivery["Live alert dispatch"]
    Delivery --> UI["Trader workspace"]
    UI --> API
    API --> Daily["Daily backtests"]
    Daily <--> DB
    Daily --> REST["Shared Twelve Data REST client"]
```

**Rules and transitions.** Conditions are compiled into trees of `all`, `any`, and comparisons. A rule keeps independent
state per symbol, fires on a false-to-true transition, and rearms when the condition becomes false. A crossing compares
the previous and current values of both operands. Missing operands make their comparison false. The browser workspace
uses the same user-scoped API as the evaluator.

**Ordering and durability.** The symbol owner serializes market ticks and rule mutations. Equal timestamps preserve
arrival order. The eval owner validates a whole batch against committed and earlier in-batch ticks before applying it.
`EVAL:` symbols use the same matcher and indicator code with a source-driven clock. They stay out of upstream
subscriptions and warm-up.

The writer holds a PostgreSQL advisory lock. Each transaction commits alerts and the checkpoints needed to resume
evaluation, including prior observations, condition results, and candle state. Eval acknowledgment follows commit. A
stream alert has a deterministic ID based on its rule, symbol, and event sequence. PostgreSQL enforces that tuple's
uniqueness. News uses a unique `(rule_id, symbol, news_item_id)` tuple. An uncertain commit stops admission and forces
recovery from the database.

**Live delivery.** A separate dispatcher publishes committed alerts to user-scoped WebSockets. The dispatcher and client
inboxes are bounded. Full queues increment drop counters, and clients recover from saved history with an inclusive
`detected_at` cursor. The Twelve Data connection sends heartbeats, reconnects with jitter, and restores subscriptions.
Crossings after a gap compare the observations actually received.

**Daily data.** Backtests evaluate closed candles in chronological order and join daily indicators by date. Crypto and
forex daily dates are UTC. Equity dates follow the exchange, with a same-day candle included after regular-session
closure is confirmed. Fundamentals use one current snapshot per endpoint and instrument across the backtest window.
Field operands support numeric array indices, such as `earnings.earnings.0.surprise_prc`. Company news and earnings use
the same rules API.

## Performance design

| Technique                         | Implementation                                                                                                                                                                                                                                                                                       |
|-----------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Parallel matching by symbol       | FNV-1a maps symbols to 16 shards. One goroutine owns each shard, and the hot path visits only rules for the tick's symbol. Each shard has a 256-entry inbox and processes up to 32 queued observations together.                                                                                     |
| Indexed threshold crossings       | Separate ascending and descending AVL trees visit only crossed price thresholds in `O(log N + K)`, where `K` is the number of crossed rules. An unchanged price skips those trees. Compound conditions use the compiled evaluator.                                                                   |
| Numeric and allocation fast paths | The threshold index uses fixed-point `int64` when a price round-trips exactly and uses the original value otherwise. The feed decodes typed frames from a reusable read buffer and releases buffers larger than 64 KiB. Stable alert ID generation takes one allocation.                                   |
| Incremental stream indicators     | Closed candles update `sma`, `ema`, `rsi`, `macd`, `bbands`, and `roc` at `1min`, `5min`, and `1h`. The engine keeps bounded candle histories and warms market indicators from closed provider candles.                                                                                              |
| Batched durable writes            | A bounded writer queue coalesces compatible changes from different market shards. PostgreSQL batches checkpoints and bulk-inserts alerts with `COPY`. Eval batches and rule mutations retain their transaction boundaries. The pool caps connections at 12 and reserves one for the writer.          |
| Bounded fan-out and admission     | The dispatcher can hold one maximum-size commit of 16,384 alerts. Each WebSocket client has 32 slots. Backtests admit up to 256 requests with at most 24 running. REST and engine queues report saturation in `/healthz`.                                                                            |
| Shared provider work              | Backtests and four refresh workers share PostgreSQL snapshots and in-flight requests. Requests coalesce by query, fundamentals by symbol and endpoint, and history uses fixed request sizes to improve cache reuse. Fundamentals expire after 18 hours and the cache prunes to 65,536 retained rows. |
| REST credit budget                | One budget covers warm-up, backtests, refresh, and news. Under the hackathon contract each call costs one credit. The process permits 610 credits per UTC minute, including at most 500 for background work. On `429`, new provider calls wait until the next minute.                                |

### Measured results

- An isolated PostgreSQL and WebSocket load test on the 8-vCPU VM used 256 users, 2,048 rules, and 24,576 ticks per run.
  At roughly 11,500 ticks/s, the 16-shard configuration delivered committed alerts in **2.89–3.02 ms p99**, compared
  with **3.49–4.01 ms p99** for eight shards. These runs delivered all 12,288 expected alerts with zero market queue
  rejections or delivery drops.
- The in-memory threshold matcher took about **65 ns** with zero allocations when 1,024 thresholds were outside the
  crossed range. Stable alert ID generation took about **50 ns** with one allocation. Run `make bench` to measure the
  current build on your machine.
- Four refresh workers served **2,048 instruments for 256 users** in a deterministic test. The cold sweep fetched 10,242
  responses, including two fundamental endpoints per instrument. With the clock fixed, the warm sweep issued zero
  upstream requests. A separate public HTTPS test matched the latest closed BTC/USD candle across 32 concurrent
  backtests against live Twelve Data.

The load results use generated ticks and measure source-to-durable WebSocket delivery on the isolated stack. The public
evaluator measures from the provider's source timestamp. Its Level 9 release regression measured 13.857 s median and
14.083 s maximum, so the end-to-end live latency requirement for Level 5 remains unverified.

## API and workspace

| Method         | Path                                                | Purpose                                                              |
|----------------|-----------------------------------------------------|----------------------------------------------------------------------|
| `POST` / `GET` | `/users/{user_id}/rules`                            | Create or list rules.                                                |
| `DELETE`       | `/users/{user_id}/rules/{rule_id}`                  | Delete a rule.                                                       |
| `GET`          | `/users/{user_id}/rules/{rule_id}/backtest?days=30` | Backtest over the requested number of closed trading candles.        |
| `GET`          | `/users/{user_id}/alerts?since=...`                 | Read history in ascending detection order.                           |
| `GET`          | `/users/{user_id}/alerts/live`                      | Open a WebSocket for committed alerts.                               |
| `POST`         | `/eval/ticks`                                       | Apply an ordered tick batch and wait for its durable result.         |
| `GET`          | `/healthz`                                          | Read health, feed, queue, persistence, and provider budget counters. |

Alerts record `triggered_at` from the source event and `detected_at` separately. The workspace shows the newest source
events first. It supports visual rule creation, custom JSON conditions, filtering, backtests, and switching between five
recently used workspaces. The public judging deployment uses the workspace ID as the API scope. Anyone with the ID can
access that workspace.

## Verify and release

```sh
make check
make lint
make bench
```

`make check` runs build, vet, and race tests. To include PostgreSQL integration tests, set
`SENTRYBELL_TEST_DATABASE_URL` to a separate disposable database. Use a golangci-lint build that supports the Go 1.27
toolchain.

From the organizers' `evals` directory, use the public URL or a key-enabled local instance. Save state before a hard
restart of the app process, then run the restart phase against the same PostgreSQL database.

```sh
python3 run_evals.py --url "$SENTRYBELL_URL" --only validation,crud,daily,fundamentals,stream --save-state /tmp/sentrybell-eval-state.json
python3 run_evals.py --url "$SENTRYBELL_URL" --after-restart /tmp/sentrybell-eval-state.json
```

| Level                 | Verification                                                                                                                                                                                                  |
|-----------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 1 · Daily backtests   | Official evaluator 13/13.                                                                                                                                                                                     |
| 2 · Live stream       | Official evaluator 9/9 on crypto and forex.                                                                                                                                                                   |
| 3 · Restart recovery  | Official evaluator 3/3 after `SIGKILL`.                                                                                                                                                                       |
| 4 · Stream indicators | 180 values compared with Twelve Data across all three intervals. Public replay covered 9,219 ticks, with maximum relative error of 0.00000014%. Live warm-up and indicator recovery were verified separately. |
| 5 · Stream at scale   | Throughput and delivery latency measured under generated load. The public live check remains above the one-second target.                                                                                                          |
| 6 · Fundamentals      | Official evaluator 3/3, plus independent field path and missing-value tests.                                                                                                                                  |
| 7 · Provider scale    | Deterministic 2,048-instrument refresh and global `429` tests, plus live candle parity with 32 concurrent users.                                                                                              |
| 8 · News and earnings | Live NVDA publications tested for rule and workspace isolation, poll deduplication, and recovery after `SIGKILL`.                                                                                             |
| 9 · Trader UI         | Public Chrome verified rule creation, WebSocket alert delivery, mobile views, history order, workspace switching, and a 365-day BTC/USD backtest.                                                             |

The deployed process runs as an unprivileged user under [systemd](deploy/sentrybell.service), with PostgreSQL and a TLS
reverse proxy. Runtime credentials live in `/etc/sentrybell/sentrybell.env` on the host. On a provisioned
VM, [the publish script](deploy/publish.sh) builds a selected commit and invokes the SSH release helper. The helper
verifies the binary checksum, switches releases atomically, and rolls back if local readiness fails.

```sh
bash deploy/publish.sh user@server https://sentrybell.com HEAD
```
