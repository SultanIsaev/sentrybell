# SentryBell

SentryBell evaluates user-scoped price rules on Twelve Data's WebSocket and accepts deterministic ticks from the public grading API. PostgreSQL stores rules, evaluation checkpoints, and alert history.

## Run

Build with Go 1.27 and point the process at a dedicated PostgreSQL database. The database role needs permission to create tables and indexes on first startup.

```sh
go build -o /tmp/sentrybell ./cmd/sentrybell
export SENTRYBELL_DATABASE_URL='postgres://sentrybell@127.0.0.1/sentrybell?sslmode=disable'
/tmp/sentrybell
```

Set `TWELVE_DATA_API_KEY` in the process environment to connect to Twelve Data. `TWELVE_DATA_WS_URL` can point at a WebSocket test provider. When neither variable is set, the service accepts eval ticks and reports `feed_enabled: false`. The HTTP default is `127.0.0.1:8080`, overridable through `SENTRYBELL_HTTP_ADDR`.

- `GET /healthz` reports readiness, feed activity, and aggregate queue, timing, and persistence counters.
- `GET /openapi.yaml` describes the graded API and recursive rule schema.
- `POST /users/{user_id}/rules` accepts a rule definition.
- `GET /users/{user_id}/alerts?since=...` returns committed history ordered by `detected_at`. Include a narrower `since` when more than 10,000 rows match.

For a release, run the binary as an unprivileged systemd service with `Restart=on-failure`, a private environment file, and a TLS reverse proxy to the loopback listener. The [systemd unit](deploy/sentrybell.service) uses `/opt/sentrybell/current/sentrybell` and reads `/etc/sentrybell/sentrybell.env`. The [environment template](deploy/sentrybell.env.example) assumes local PostgreSQL with peer authentication for the `sentrybell` OS and database roles. Store the filled environment file outside Git with root-only permissions. The grading routes `/users/...` and `/eval/ticks` accept requests without credentials. User IDs scope records and confer no authentication. Use a grader-specific instance for public judging.

## Evaluation and recovery

A tick visits only the compiled rules indexed under its normalized symbol. Each rule and symbol starts with independent state. A rule fires on the first true result and rearms when the condition becomes false. A crossing needs a previous observation for that rule. A single owner serializes rule mutations and both tick sources. The waiting room and request size are bounded.

An eval batch checks every timestamp against committed and earlier in-batch timestamps before evaluation. Equal timestamps preserve arrival order. The transaction writes checkpoints and alerts together. The HTTP acknowledgment follows commit, so alert history is immediately queryable. Firing identity combines rule ID, symbol, and the checkpoint's event sequence, with a matching database uniqueness constraint. If a commit outcome is uncertain, the process stops admission and exits. On relaunch it loads committed rules, previous observations and root results before accepting ticks. The writer holds a PostgreSQL session advisory lock for single-process ownership.

The WebSocket client sends heartbeats, reconnects with bounded jitter, and restores market subscriptions. It accepts equal source timestamps in receive order and counts older timestamps as stale. `EVAL:` symbols stay out of subscriptions. The provider documents price timestamps, with no replay cursor or event ID in the payload. On a gap the engine resumes from its last committed observation, and crossings compare observations actually received. A fresh request that repeats an equal-timestamp sequence is indistinguishable from legitimate ticks when the source provides no idempotency key.

Level 2 price comparisons and Level 3 checkpoint recovery are implemented. The server stores daily indicator definitions for validation and CRUD, while daily evaluation and backtests are outside this release. The service makes no Twelve Data REST requests. WebSocket subscriptions consume the provider's separate symbol allowance.

Run the official evaluator from the organizers' `evals` directory. First run the implemented sections and save the stream state. Send `SIGKILL` to SentryBell alone, restart it against the same database, and run the restart phase.

```sh
python3 run_evals.py --url "$SENTRYBELL_PUBLIC_URL" --only validation,crud,stream --save-state /tmp/sentrybell-eval-state.json
python3 run_evals.py --url "$SENTRYBELL_PUBLIC_URL" --after-restart /tmp/sentrybell-eval-state.json
```

The official evaluator passed locally with PostgreSQL and a simulated WebSocket provider. Validation passed 8/8, CRUD 5/5, stream 9/9, and restart 3/3 after `kill -9`. An independent HTTP check covered multi-symbol atomic rejection, visibility after acknowledgment, nanosecond event time, inclusive history filtering, and rearming after restart. With the hackathon Twelve Data key, the official public HTTPS run passed validation 8/8, CRUD 5/5, and Level 2 stream 9/9, including BTC/USD, ETH/USD, and EUR/USD. After `kill -9`, the official Level 3 restart check passed 3/3. Rules and alert counts survived, and a new live rule fired within 30 seconds. The stream run measured 16.138 s median and 16.219 s maximum from source timestamp to detection, so it does not verify Level 5 latency.
