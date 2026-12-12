# SentryBell

SentryBell evaluates user-scoped price rules on Twelve Data's WebSocket, runs historical daily backtests with fundamental fields, watches company press releases, and accepts deterministic ticks from the public grading API. PostgreSQL stores rules, evaluation checkpoints, and alert history.

## Run

Build with Go 1.27 and point the process at a dedicated PostgreSQL database. The database role needs permission to create tables and indexes on first startup.

```sh
go build -o /tmp/sentrybell ./cmd/sentrybell
export SENTRYBELL_DATABASE_URL='postgres://sentrybell@127.0.0.1/sentrybell?sslmode=disable'
/tmp/sentrybell
```

Set `TWELVE_DATA_API_KEY` in the process environment to connect to Twelve Data. `TWELVE_DATA_WS_URL` can point at a WebSocket test provider. When neither variable is set, the service accepts eval ticks and reports `feed_enabled: false`. The HTTP default is `127.0.0.1:8080`, overridable through `SENTRYBELL_HTTP_ADDR`.

- `GET /healthz` reports readiness, feed activity, daily refresh progress, the REST credit budget, and aggregate queue, timing, and persistence counters.
- `GET /openapi.yaml` describes the graded API and recursive rule schema.
- `GET /ui/` opens the trader workspace and uses the same API as the evaluator.
- `POST /users/{user_id}/rules` accepts a rule definition.
- `GET /users/{user_id}/alerts?since=...` returns committed history ordered by `detected_at`. Include a narrower `since` when more than 10,000 rows match.
- `GET /users/{user_id}/alerts/live` upgrades to WebSocket. Each text frame contains one committed alert for that user.
- `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` returns the firings over the last N closed trading candles per symbol. Dates use `YYYY-MM-DD`.

For a release, run the binary as an unprivileged systemd service with `Restart=on-failure`, a private environment file, and a TLS reverse proxy to the loopback listener. The [systemd unit](deploy/sentrybell.service) uses `/opt/sentrybell/current/sentrybell` and reads `/etc/sentrybell/sentrybell.env`. The [environment template](deploy/sentrybell.env.example) assumes local PostgreSQL with peer authentication for the `sentrybell` OS and database roles. Store the filled environment file outside Git with root-only permissions. The grading routes `/users/...` and `/eval/ticks` accept requests without credentials. User IDs scope records and confer no authentication. Use a grader-specific instance for public judging.

On the existing VM, publish a specific commit with [the deployment script](deploy/publish.sh). Use an SSH account authorized to run the installed `/usr/local/bin/sentrybell-release` helper and verify the host key before the first deployment.

```sh
bash deploy/publish.sh user@server https://sentrybell.com HEAD
```

The script builds the selected commit for Linux amd64, uploads it over SSH with its SHA-256, and checks public readiness. Set `SENTRYBELL_DEPLOY_PORT` for a different SSH port or `SENTRYBELL_DEPLOY_GOARCH` for a different VM architecture. The installed helper serializes deployments, switches the release symlink, restarts SentryBell, and rolls back if local readiness fails.

## Trader workspace

Open `/ui/` to build price, indicator, fundamental, and news rules. Use the custom JSON option for condition trees and provider options. Active rules can be searched, filtered, deleted, or backtested where applicable. Alert history shows the triggering time, the detection time, and the recorded values. WebSocket updates use the history endpoint to recover missed alerts.

The browser creates a workspace ID on first use and remembers the five most recently used workspaces, with the current one first. Switch from the workspace menu or enter an existing ID. Click outside the menu or press Escape to close it. The public judging deployment uses the API's user ID for scope. Anyone with the ID can access that workspace.

The dashboard sorts alerts by event time, newest first, then by alert ID for equal timestamps. The history period filters by detection time, and the API returns alerts oldest first by detection time.

A Chrome smoke test on public HTTPS created a rule, received the firing over WebSocket, opened its history, deleted the rule, and verified workspace isolation. It also checked the mobile form and ran a 365-day BTC/USD backtest with Twelve Data.

## Evaluation and recovery

Every rule and symbol starts with independent observations. A rule fires on a transition to true and rearms when the condition becomes false. A crossing needs a previous observation for that rule.

FNV-1a routes market ticks into sixteen shards with 256 queued commands each. One goroutine per shard owns its matching state and processes up to 32 queued observations together. FIFO pause markers let the catalog owner coordinate stream-rule mutations with the affected shards before acknowledging the request. Eval symbols stay with the catalog owner so a multi-symbol eval batch can validate and commit atomically.

New standalone price-versus-literal crossings use per-symbol AVL trees for ascending and descending thresholds. A tick visits only the crossed range. The unchanged-price path skips the trees. The first eligible observation is tracked by a durable activation sequence. Compound rules and older rules without activation metadata use the general condition evaluator. Prices in the crossing index use integer units at eight decimal places when the input round-trips exactly. Greater precision or magnitude uses the original numeric value.

An eval batch checks every timestamp against committed and earlier in-batch timestamps before evaluation. Equal timestamps preserve arrival order. One bounded persistence queue feeds PostgreSQL. Neighboring changes from different market shards can share a transaction. Eval batches and rule mutations retain their own transactions. Checkpoints and alerts commit together, and the eval acknowledgment follows commit. The alert ID encodes rule ID, symbol, and event sequence with one allocation. PostgreSQL also enforces that tuple's uniqueness. If the commit outcome is uncertain, the process stops admission and exits. On relaunch it loads committed rules, previous observations and root results before accepting ticks. The writer holds a PostgreSQL session advisory lock for single-process ownership.

Committed alerts enter a separate delivery queue sized for one maximum-size commit of 16,384 alerts. The dispatcher sends them through 32-slot per-client queues. Full delivery queues drop live messages and increase the corresponding health counters. History provides recovery by inclusive `detected_at`, and clients can deduplicate by `alert_id`.

The upstream WebSocket client sends heartbeats, reconnects with bounded jitter, and restores market subscriptions. It reuses its frame buffer and releases buffers larger than 64 KiB. It accepts equal source timestamps in receive order and counts older timestamps as stale. `EVAL:` symbols stay out of subscriptions. The provider documents price timestamps, with no replay cursor or event ID in the payload. On a gap the engine resumes from its last committed observation, and crossings compare observations actually received. A fresh request that repeats an equal-timestamp sequence is indistinguishable from legitimate ticks when the source provides no idempotency key.

## Stream candles and indicators

Rules can use `sma`, `ema`, `rsi`, `macd`, `bbands`, and `roc` at `1min`, `5min`, and `1h`. For example, `{"indicator":{"name":"rsi","interval":"5min","time_period":14}}` reads the last closed RSI value. Use `field` for `macd_signal`, `macd_hist`, `upper_band`, `middle_band`, or `lower_band`. The indicator defaults follow Twelve Data. Supported input series are `open`, `high`, `low`, and `close`. Streaming Bollinger Bands use SMA and support `sd`.

Both the market feed and `/eval/ticks` use UTC time buckets driven by source ticks. The first tick in a new bucket closes the previous observed candle, updates the incremental indicator state, and evaluates rules with the new tick price. Empty buckets are skipped. The alert retains that firing tick's timestamp. A crossing compares the respective price and indicator values observed on the previous tick with the current values.

On market rule creation the engine fetches closed `/time_series` candles through the shared REST client before acquiring shard ownership. Pending warm-up bars that overlap the first source tick's candle are discarded. `EVAL:` symbols never request REST warm-up. Candles and accumulators are checkpointed in the same PostgreSQL transaction as rule progress and alerts. For each symbol the engine bounds active configurations and retains 256 recent candles per interval to seed newly added configurations.

Daily indicators and fundamentals belong to daily backtests. Combining either with stream indicators returns an actionable 400. Price operands can be combined with stream indicators.

## Daily backtests

Backtests read an immutable snapshot of the user's rule and evaluate each symbol independently using the shared condition tree. The price operand is the daily close. Indicator values come from the corresponding Twelve Data endpoint and are joined to candles by date. A missing indicator value makes comparisons with that operand false. Two earlier candles seed the prior operands and condition state when available. Backtest results stay out of live alert history.

Crypto and forex use the provider's UTC daily dates. Equities use exchange-local dates and include a same-day candle when Twelve Data reports the regular session closed and the next open on a later date. A same-day equity candle is omitted if closure cannot be verified. The last N means N observed closed candles, including gaps in exchange calendars.

Daily indicator definitions use `interval: "1day"` and support Twelve Data parameters such as `time_period` and `series_type`. For multi-output indicators, use `field` to select the output when there is no default. The Twelve Data indicator catalog supplies allowed parameters and outputs. Daily definitions with indicators or fundamental fields are used by backtests. Price-only rules can also evaluate live ticks.

Use a field operand such as `{"field":"earnings.earnings.0.eps_actual"}` or `{"field":"statistics.valuations_metrics.trailing_pe"}`. The first component names the Twelve Data endpoint. The rest select JSON object keys and zero-based array indices. Endpoint-named response wrappers can be written explicitly or omitted when the first key is absent at the top level. Each symbol gets one snapshot of current values for the entire backtest, including its initial lookback bars. Missing and nonnumeric values make the containing comparison false. The instrument type determines whether issuer earnings apply, so funds can use fund statistics while their issuer earnings stay unavailable.

The engine shares 610 REST credits per UTC minute across backtests, stream warm-up, daily refresh, and news polling. Each upstream call spends one credit under the hackathon contract. Daily refresh and news use up to 500 credits and six of eight concurrent REST slots, leaving the rest available to foreground requests. A provider `429` pauses new requests from both groups until the next UTC minute. Backtests can use cached data during the pause. A cold request propagates the next eligible minute in `Retry-After`. WebSocket subscriptions use a separate allowance.

Four workers refresh active backtest inputs, with five minutes between sweeps. The catalog hands over immutable rule snapshots before any provider I/O. Workers group candles per symbol, fundamentals per symbol and endpoint, and indicators by their provider query. Price-only market rules are also eligible for backtests and can share preloaded candles. A refresh worker waits at the credit boundary and resumes the same symbol. The backtest route admits up to 256 requests with at most 24 executing at once and one 12-second deadline for waiting and execution. The PostgreSQL pool has 12 connections, including one reserved for the durable writer.

Backtests and the refresher share PostgreSQL snapshots and in-flight requests. Candle queries use the latest eligible closed date as their upper bound. Indicator queries use the last actual candle date. If the provider has yet to publish a row for the requested candle date, the engine uses the latest available closed observation and rechecks within the next refresh cycles after a 20-minute cache lifetime. Fundamental snapshots expire after 18 hours and are decoded once per endpoint during a backtest. The cache prunes expired entries and caps retained rows at 65,536 on each sweep. Snapshots can be reused after a process restart.

## News and earnings

Use the same rule endpoint to watch for new press releases for market symbols.

```json
{"name":"NVDA press releases","symbols":["NVDA"],"condition":{"news":{}}}
```

By default the rule starts with publications at or after its creation time. Set `condition.news.lookback_hours` between 1 and 168 to include recent releases already published when the rule is created. For example, `{"news":{"lookback_hours":24}}` includes the preceding day. The worker polls Twelve Data `/press_releases` for active news symbols roughly every 20 seconds, sharing the REST budget with daily backtests. Reads are outside the catalog gate. The gate rechecks active subscriptions and the publication cutoff before writing alerts.

The provider's publication ID is stored with each alert. A PostgreSQL uniqueness constraint on `(rule_id, symbol, news_item_id)` keeps repeats from generating a second alert, including retries and restarts. A single publication can alert two rules or two symbols independently. News alerts use the publication timestamp as `triggered_at`. Their values include `news_id`, `title`, and `source` when supplied. News rules appear in the existing rules API and their alerts appear in the existing user-scoped history. Daily earnings remain available through `field`, including `earnings.earnings.0.surprise_prc`.

Run the official evaluator from the organizers' `evals` directory. First run the implemented sections and save the stream state. Send `SIGKILL` to SentryBell alone, restart it against the same database, and run the restart phase.

```sh
python3 run_evals.py --url "$SENTRYBELL_PUBLIC_URL" --only validation,crud,daily,fundamentals,stream --save-state /tmp/sentrybell-eval-state.json
python3 run_evals.py --url "$SENTRYBELL_PUBLIC_URL" --after-restart /tmp/sentrybell-eval-state.json
```

## Verified release

The official evaluator passed on the public HTTPS release with the hackathon Twelve Data key. The Level 6 fundamentals section passed 3/3. The public evaluator has no news section. An independent Level 8 check against the public release ingested two live NVDA releases with a 24-hour lookback. Both alerted two separate rules once each. Repeat polls and a hard restart left the original alerts intact with no duplicates. A PostgreSQL integration test verifies that the same provider ID can alert separate rules and symbols. Level 1 daily backtests passed 13/13, Level 2 live stream passed 9/9, and Level 3 restart passed 3/3 after `kill -9`. Validation passed 8/8 and CRUD 5/5. BTC/USD, ETH/USD, and EUR/USD produced the expected live results. After restart, rules and alert counts survived and a new live rule fired within 30 seconds. A public WebSocket check also verified that an indexed crossing used its durable previous price after the restart and produced a distinct alert at an equal source timestamp.

The public evaluator has no Level 4 section. An independent check compared 180 indicator outputs to Twelve Data on the same closed BTC/USD candles at all three stream intervals. A public API replay of 9,219 ticks rebuilt those candles and checked all ten alert outputs per interval. Max relative error was 0.00000014%, inside the 0.5% requirement. A live BTC/USD rule confirmed that its SMA was ready on a source tick after REST warm-up. After SIGKILL, the open candle and EMA state recovered from PostgreSQL, and a repeated tick at the next candle boundary produced exactly one alert.

Independent checks cover multi-symbol atomic rejection, visibility after acknowledgment, nanosecond event time, inclusive history filtering, dynamic indicator crossings, missing indicator observations, zero-based fundamental indices, the live statistics endpoint, missing ETF earnings, and rearming after restart. The Level 7 release's stream regression measured 56.083 s median and 56.876 s maximum from source timestamp to detection. Level 5 latency remains unverified.

## Local load verification

A local run drove 6,144 provider-style WebSocket ticks at about 5,000 ticks/s through PostgreSQL with 256 users, 2,048 rules, and 256 symbols. All 3,072 expected alerts were present in history. Across 384 alerts sampled on 32 WebSocket clients, source-to-durable-delivery latency was 1.32 ms at p50 and 3.90 ms at p99. The engine reported zero market rejections, persistence failures, dispatcher drops, and slow-client drops in that run. This measures a generated workload on one machine.

On the same machine, the in-memory benchmark with 1,024 thresholds outside the swept range went from 150–154 μs per tick to 4.0–4.2 μs through the new queues. The isolated threshold matcher took about 65 ns with zero allocations. Each stable alert ID took about 50 ns with one allocation.

The public evaluator has no Level 7 section. The independent refresh test runs four workers over 2,048 instruments shared by 256 users. One cold sweep fetched 10,242 responses, including two distinct fundamental endpoints per instrument. With the clock fixed, the second sweep used the same snapshots and made zero upstream requests. Separate checks cover the last closed trading day through a weekend and session close, fundamental expiration, persistence across PostgreSQL store reopen, and 2,440 charged requests across four simulated minutes with a provider `429` test.

On public HTTPS, 32 concurrent backtests matched the exact last closed BTC/USD candle returned by live Twelve Data, dated 2026-12-11. The thousands-of-instruments run used a simulated provider.
