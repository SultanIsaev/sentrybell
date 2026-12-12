# AGENTS.md — SentryBell

Work as a Staff Go backend engineer building SentryBell, a real-time market alert engine.
Prioritize deterministic rule evaluation, concurrency correctness, bounded resource use, and operational simplicity.
Aim for sub-millisecond matching latency during feed floods and zero allocations for non-firing threshold matches.

## Scope and priorities

- Build a Go alert engine for the Twelve Data backend hackathon. The official `hackathon-backend/README.md` governs API
  behavior, rule semantics, scoring, and submission. Use its public evaluator as a regression suite and cover additional
  cases with independent tests.
- A level scores only when it passes in full. At least one of Level 1 (daily data) or Level 2 (live stream) is required.
  Prioritize a verified Level 2 on public HTTPS, then Level 3 (restart recovery). Add further levels according to the
  time remaining and the cost of verifying them.
- Keep changes focused. Before changing concurrent or durable state, identify its owner, the ordering guarantee, and the
  behavior on failure. Document the invariants that matter to future changes.

## Public API

| Method and path                                         | Contract                                                                                                                                                                  |
|---------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `POST /users/{user_id}/rules`                           | Create a rule and return `201 {"rule_id":"..."}`.                                                                                                                         |
| `GET /users/{user_id}/rules`                            | Return `{"rules":[...]}` with `rule_id`, `name`, `symbols`, and `condition`.                                                                                              |
| `DELETE /users/{user_id}/rules/{rule_id}`               | Delete a rule owned by the user.                                                                                                                                          |
| `GET /users/{user_id}/alerts?since=`                    | Return `{"alerts":[...]}` with `alert_id`, `rule_id`, `symbol`, `triggered_at`, `detected_at`, and `values`. Filter inclusively by `detected_at` and return oldest first. |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | Return `{"alerts":[...]}` with `symbol`, `triggered_at` as `YYYY-MM-DD`, and `values` for each backtest firing.                                                           |
| `POST /eval/ticks`                                      | Evaluate a batch and return `200 {"accepted":N}` after alerts are durable and queryable.                                                                                  |

- Keep the grading routes reachable over public HTTPS. The evaluator calls `/eval/ticks` with only
  `Content-Type: application/json`. Keep user-scoped reads, deletes, backtests, and any live delivery isolated. A user
  ID in the path is a scope identifier.
- Return actionable `400 {"error":"..."}` responses for invalid inputs, including unsupported operators and intervals.
  Keep a machine-readable API description with the recursive rule schema in sync with the handlers.
- Use UTC RFC 3339 timestamps for live alerts and preserve source precision. Set `triggered_at` from the firing tick or
  candle and record the time of detection separately in `detected_at`. Store the operand values at firing time.

## Evaluation semantics

- A rule has a name, a symbol list, and a tree of `all`, `any`, or binary comparisons. Evaluate each rule independently
  for each symbol. A transition from false to true fires once. A later false result rearms the rule. A plain comparison
  can fire on its first observation. A crossing needs a previous observation.
- Implement `gt`, `gte`, `lt`, and `lte` on current operands. For `crosses_above`, previous left must be at most
  previous right and current left must exceed current right. For `crosses_below`, previous left must be at least
  previous right and current left must be below current right. Use the corresponding previous value of each dynamic
  operand. Update prior state even when another branch determines the root result.
- Resolve literals, price, indicators, and fundamental fields through focused operand implementations. A comparison with
  an unavailable operand is false. Fundamental paths support numeric array indices. Snapshot current fundamental values
  for the backtest window.
- Use the latest tick for stream price and the daily candle close for daily price. Evaluate backtests over closed
  candles in chronological order. A trading day is a day with a daily candle for that symbol.
- When implementing Level 4, build stream candles from ticks and calculate indicators incrementally from closed candles.
  Cover `1min`, `5min`, and `1h`, and support `sma`, `ema`, `rsi`, `macd`, `bbands`, and `roc`. Warm up market symbols
  with `/time_series` and verify the 0.5% tolerance against the API on the same candles. Use `1day` for daily rules.

## Feed, ordering, and durability

- Use live Twelve Data WebSocket prices for Level 2. Handle heartbeat, reconnect with bounded backoff and jitter, and
  restore subscriptions. Document the feed's ordering and replay behavior. Several distinct ticks can share a timestamp.
  Preserve their order and use a stable event identity for deduplication where the source provides one.
- Use the same candle, indicator, rule, and alert logic for WebSocket and eval ticks. Reserve the `EVAL:` namespace for
  evaluator data. Keep it out of market subscriptions and REST warm-up. Drive its time from tick timestamps and close a
  candle when the first tick of the next bucket arrives.
- Validate a whole eval batch before applying any of it. A `400` leaves every symbol unchanged. Check per-symbol
  timestamp order against committed state, including earlier ticks in the batch, under the same ownership that applies
  the batch. Keep the validation and commit safe when requests overlap. A tick earlier than the previous tick is
  invalid.
- Give every logical firing a stable identity across retries. Persist the alert and evaluation progress together so a
  crash after commit cannot create a second alert on recovery. Use a database uniqueness constraint as the final guard.
  Restore rules, the prior observations and condition state needed for the next evaluation, and eval clock and candle
  state when applicable. Verify recovery with `kill -9` and a relaunch. The stream must recover within 30 seconds for
  Level 3.
- Keep durable alert creation independent of live delivery. Bound the delivery queue per client and account for
  slow-client drops. Alert history remains the recovery path for clients.

## Architecture and operating limits

- Build a modular monolith with small interfaces at feed, storage, and delivery boundaries. Define interfaces in their
  consumers and wire implementations explicitly. Keep the entry point thin and packages organized around their
  responsibilities. Follow the toolchain in `go.mod`.
- Index active rules by symbol so a tick only visits relevant rules. Compile or validate conditions when rules change.
  Give each symbol's runtime state one owner and serialize its ticks and rule mutations. A bounded worker or shard queue
  is appropriate when concurrent evaluation needs it. Acknowledge mutations after they take effect.
- Keep network and database calls out of the per-rule evaluation loop. Bound queues, history, caches, request sizes, and
  evaluation concurrency. Make saturation and feed gaps observable. Return explicit failure if an eval request cannot be
  completed. Choose queue sizes and worker counts using measured workloads.
- Coordinate Twelve Data REST requests through one budget of 610 credits per minute for the engine. Charge one credit
  per call under the task contract. Share data and in-flight requests across users and rules. On `429`, defer requests
  until the next minute. For Level 7, keep daily data current through the last trading day and fundamentals at most one
  day old.
- Prefer PostgreSQL with `pgx` and explicit SQL for transactional state. Own the lifecycle of goroutines, timers, and
  connections. Propagate context and deadlines. On shutdown, stop admission, drain accepted work within a deadline,
  commit pending durable state, and close clients and storage.
- Use structured `log/slog` logging and aggregate counters for hot-path errors. Measure queue wait separately from
  evaluation latency. For Level 5, verify bounded memory and end-to-end latency below one second with hundreds of users
  and thousands of rules.

## Optional levels

- For Level 6, resolve fundamental fields generically by endpoint and response path. For Level 8, use that field model
  for earnings and route news rules through the same rules API. Deduplicate news firings per rule, symbol, and news
  item.
- For Level 9, provide a web UI that lets traders create rules and quickly see what's active and what has fired. Use the
  same user-scoped API as the evaluator.

## Verification and release

- Prefer the standard library and `testing`. The organizers favor domain-oriented packages, Cobra commands, and
  `gin.New()` with explicit middleware. Use dependencies where they simplify actual requirements.
- Run `gofmt` on changed Go files and verify with `go build ./...`, `go vet ./...`, `go test -race -count=1 ./...`, and
  `golangci-lint run` with default settings. Use deterministic inputs and explicit synchronization in concurrency tests.
- Cover exact crossing boundaries, nested conditions, missing data, multi-symbol rule isolation, out-of-order batches
  with no partial effects, alert visibility after eval acknowledgment, and replay after a hard restart. Check overload
  and concurrent mutations when changing the engine. Report what ran and which checks remain unverified.
- Run the official `python3 evals/run_evals.py --url <url>` from the task repository. Verify live stream delivery with
  forex or crypto on Saturday. Use public fixtures as tests and keep production behavior general.
- Deploy a Go binary under an unprivileged systemd service behind a TLS reverse proxy. Keep secrets and live environment
  files outside Git. Verify readiness, the public API, and restart behavior on the deployed instance.
- Submit the HTTPS URL, repository, and README by 19:12 Dubai time. Document how to run it, which levels are verified,
  how ticks find rules, how duplicate alerts are prevented, and how REST credits are spent. Demo at 19:45 Dubai time.
- Confirm the organizers' policy before importing any prior implementation and record its provenance if reuse is
  permitted. Preserve the full task-related AI transcripts for separate submission, redacting only secrets and personal
  messages as the task permits.
