# ledger-worker

Crash-safe Python background workers for webhooks, email, SMS, payments and CRM updates, built on a **PostgreSQL job ledger**.

> **Demonstration project.** I built it to show how I approach this kind of system. Stripe, Twilio, Resend and the CRM are **fakes** by default (`ledgerworker/adapters/fakes.py`), so it runs and tests with no paid APIs or accounts. Live adapters are in `ledgerworker/adapters/live.py`. Their retry logic is unit-tested against mocked HTTP, but they have not been run against the real services.

![CI](https://github.com/KlyneZyro/ledger-worker/actions/workflows/ci.yml/badge.svg)

## Exactly-once in one sentence

Verify the HMAC signature on the raw body, then in **one transaction** insert the event into an inbox table whose primary key is the provider's event ID (`ON CONFLICT DO NOTHING`) and enqueue a job with a `UNIQUE` idempotency key. Workers claim jobs with `SELECT … FOR UPDATE SKIP LOCKED` under a lease and commit their DB changes and the "done" mark together. Every outbound call reuses the job's idempotency key, so redeliveries and post-crash retries can't apply the effect twice.

## Architecture

```mermaid
flowchart LR
    S[Stripe] -- signed webhook --> API
    T[Twilio inbound SMS] -- X-Twilio-Signature --> API
    L[Lead forms] -- HMAC-SHA256 + Idempotency-Key --> API
    API[FastAPI<br/>verify, dedupe, enqueue<br/>one transaction] --> DB[(PostgreSQL<br/>webhook_events<br/>jobs ledger<br/>payments, opt-outs)]
    DB --> W1[worker 1]
    DB --> W2[worker 2..n]
    W1 & W2 -- idempotency key --> P[Adapters<br/>email / SMS / CRM<br/>fake or live]
    W1 & W2 -- heartbeat --> DB
    M[monitor] -- stale workers, dead jobs, backlog --> A[alerts outbox -> Slack/Discord webhook]
    DB --> M
```

| Piece | File | What it does |
|---|---|---|
| Inbox + ledger schema | `ledgerworker/schema.sql` | `webhook_events` (PK = provider event ID), `jobs` (UNIQUE idempotency key, status, attempts, lease), state tables |
| Ledger | `ledgerworker/ledger.py` | enqueue / claim / complete / fail, leases, fencing, per-client advisory locks |
| Webhook API | `ledgerworker/api.py` | Stripe, Twilio SMS and lead webhooks; `/healthz`, `/readyz`, `/status` |
| Signatures | `ledgerworker/signing.py` | HMAC-SHA256 `t=…,v1=…` with timestamp tolerance and key rotation; Twilio's HMAC-SHA1 scheme |
| Worker | `ledgerworker/worker.py` | claim → handler → commit loop, heartbeat thread, graceful SIGTERM, DB reconnect, systemd watchdog |
| Stripe handlers | `ledgerworker/handlers/stripe_events.py` | payments, refunds, disputes, cancellations, out-of-order safe |
| Leads / email / SMS / CRM | `ledgerworker/handlers/leads.py` | fan-out follow-ups, STOP check at send time |
| Retries | `ledgerworker/retry.py` | exponential backoff with jitter, `429 Retry-After` (seconds or HTTP-date) |
| Monitor + alerts | `ledgerworker/monitor.py`, `alerts.py` | stale heartbeats, dead jobs, backlog → deduplicated alerts |

## How exactly-once is enforced (layer by layer)

1. **Authentic:** signatures are checked against the raw bytes with `hmac.compare_digest`. Requests older or newer than 300 s are rejected, which blocks replay. Several `v1=` values are accepted so secrets can be rotated.
2. **Recorded once:** `webhook_events` has `PRIMARY KEY (provider, event_id)`. A duplicate delivery inserts nothing, enqueues nothing and still returns `200`, so the provider stops retrying.
3. **Enqueued once:** `jobs.idempotency_key` is `UNIQUE`. Child jobs (for example, lead → CRM + email + SMS) use derived keys (`lead:acme:42:email`) and are inserted in the same transaction that marks the parent done.
4. **Claimed by one worker:** `FOR UPDATE SKIP LOCKED` means workers never block on or double-claim a row.
5. **One worker per client:** the claimer takes a session advisory lock `pg_try_advisory_lock(7311, hashtext(client_id))` and holds it for the whole job. Postgres releases it automatically if the worker's connection dies.
6. **Atomic completion:** the handler's DB writes, its child jobs and `status='done'` commit in one transaction. A crash rolls all of them back together.
7. **Fenced:** `complete`/`fail` only update `WHERE lease_owner = me AND attempts = n`. A worker whose lease expired and was reclaimed can't overwrite the new owner's result.
8. **Idempotent side effects:** the job's key is passed to every provider call. Stripe and Resend honour `Idempotency-Key`, so a retry after "sent but crashed before commit" returns the original response instead of sending again. The fakes reproduce that behaviour.

## Crash and restart behaviour

| Failure | What happens | Proven by |
|---|---|---|
| Worker `kill -9` mid-job | Connection drops, advisory lock is freed, the lease expires (default 60 s), and another worker reclaims the job (attempt 2) | `test_sigkill_mid_job_is_reclaimed_and_runs_once` (real subprocess + SIGKILL) |
| Crash after the email was sent, before commit | Retry reuses the idempotency key and the provider replays the stored response. Still exactly one email. | `test_crash_after_side_effect_before_commit_does_not_resend` |
| Crash halfway through a fan-out | Child jobs roll back with the parent. The retry creates each child exactly once. | `test_crash_mid_fanout_rolls_back_children` |
| Network partition, lease stolen | The late worker's commit is rejected (`LeaseLost`) | `test_worker_that_lost_its_lease_cannot_commit` |
| Handler hangs | The heartbeat stops extending the lease and stops pinging the systemd watchdog, so the job is reclaimed and the process restarted | `test_heartbeat_extends_lease_but_not_for_hung_jobs` |
| Deploy / `docker stop` (SIGTERM) | The worker finishes the current job, then exits 0 | `test_sigterm_finishes_current_job_then_exits` |
| Postgres restart | The worker reconnects with backoff instead of dying | `test_worker_survives_database_restart_window` |
| Duplicate webhook delivery | One event, one job, one side effect | `test_duplicate_stripe_delivery_processed_once`, `test_duplicate_lead_with_same_idempotency_key`, `test_duplicate_inbound_delivery_processed_once` |
| N workers, many clients | 60 jobs × 4 concurrent workers: every job runs once, never two at a time for the same client | `test_concurrent_workers_exactly_once_and_never_parallel_per_client` |

## Retries and rate limits

| Error | Treatment |
|---|---|
| `429` with a short `Retry-After` (≤ 5 s) | Sleep exactly that long inline, then retry |
| `429` with a long `Retry-After` | Raise `RateLimited`. The ledger sets `run_after = now() + Retry-After` and the worker moves on to other clients instead of blocking. |
| Timeouts, `5xx`, connection errors | Exponential backoff with jitter (2 s, 4 s, 8 s … capped at 10 min) |
| `4xx` (bad number, bad auth), unknown job type | `PermanentError`: job goes to `dead` straight away and raises an alert. Never retried forever. |
| `max_attempts` reached | `dead` + alert |

## Stripe events handled

| Event | Effect |
|---|---|
| `payment_intent.succeeded` | payment `succeeded`, CRM activity, receipt email |
| `payment_intent.canceled` | payment `canceled`, CRM activity |
| `charge.refunded` | `partially_refunded` / `refunded`. `amount_refunded` only goes up, so a late partial event can't undo a full refund. Customer email + CRM. |
| `charge.dispute.created` / `updated` / `closed` | `dispute_status`. On `created`, a **high alert with the evidence deadline**, because disputes need a person. |
| `customer.subscription.updated` / `deleted` | subscription status, cancel-at-period-end, CRM activity |
| anything else | acknowledged and recorded as ignored |

Stripe does not guarantee delivery order. Each object stores the `created` time of the newest event applied, and older events can't overwrite newer status (`test_partial_then_full_refund_and_late_partial_does_not_regress`, `test_refund_before_payment_event_still_lands`).

## SMS opt-out (STOP)

- Inbound Twilio webhooks are verified with Twilio's own `X-Twilio-Signature` algorithm. The test uses the example from Twilio's docs.
- `STOP, STOPALL, UNSUBSCRIBE, CANCEL, END, QUIT, OPTOUT, REVOKE` (whole message, any case or punctuation) add the number to `sms_opt_outs`. `START / YES / UNSTOP` remove it. `HELP / INFO` replies with instructions.
- The opt-out check runs **when the SMS is about to be sent**, not when it was queued, so a STOP that arrives while a follow-up waits in the queue still wins (`test_stop_suppresses_already_queued_sms`).
- Twilio's Advanced Opt-Out also blocks at the carrier level. The local list keeps the CRM accurate and avoids wasted attempts.

## Health, heartbeats, alerts

- `GET /healthz`: process is alive. `GET /readyz`: DB reachable and migrated (used by the Compose healthcheck).
- `GET /status`: queue counts by status, oldest ready job age, each worker's last heartbeat and current job, `healthy` flag.
- Workers upsert `worker_heartbeats` every 10 s, touch a heartbeat file (Docker `HEALTHCHECK`) and ping the systemd watchdog.
- `monitor` raises **deduplicated** alerts for stale workers, dead jobs and queue backlog, and delivers them to a Slack/Discord incoming-webhook URL (free) or the log.

## Run it

### Docker Compose (Postgres + API + 2 workers + monitor)

```bash
cp .env.example .env
docker compose up --build -d --wait
python scripts/send_test_webhooks.py      # signed lead + Stripe events, duplicates, a forged request
curl -s localhost:8000/status | python -m json.tool
```

### Local development

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
docker run -d --name pg -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=ledger_test -p 5432:5432 postgres:16
export TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/ledger_test
ruff check . && pytest -v
```

### systemd (plain Linux VM)

Unit files are in `deploy/systemd/`. `ledger-worker@.service` is a template (`systemctl enable --now ledger-worker@1 ledger-worker@2`) with `Type=notify`, `WatchdogSec=60`, `Restart=always`, a 90 s graceful stop and sandboxing (`ProtectSystem=strict`, `NoNewPrivileges`, …). All units pass `systemd-analyze verify`.

### Postgres roles

`sql/roles.sql` creates `ledger_owner` (owns the schema, runs migrations) and `ledger_app` (row read/write only, no `DROP`/`ALTER`/`DELETE` on the ledger), with `statement_timeout` and `idle_in_transaction_session_timeout` set.

## Test results

59 tests, run against **real PostgreSQL 16** with Python 3.13 (no SQLite stand-in). 5 consecutive runs, all green, about 10 s each. The Docker Compose stack was also built and started (all services healthy), and `scripts/send_test_webhooks.py` drained the queue with duplicates deduplicated and the forged request rejected (400).

CI (`.github/workflows/ci.yml`) runs `ruff` and `pytest` on Python 3.11, 3.12 and 3.13 against a Postgres 16 service container, then builds the image and smoke-tests the whole Compose stack.

## Working agreement

- `main` is protected: changes land through pull requests with green CI and a review. No direct pushes.
- Free and open-source first. Anything that needs a paid API (Twilio, Resend, a paid CRM tier) stays behind `ADAPTERS=live` and gets flagged before it's turned on.
- Example status report format: [`docs/status-report-example.md`](docs/status-report-example.md).

## Known limits (deliberately stated)

- **Twilio has no idempotency key.** If a worker dies after Twilio accepts an SMS but before our commit, the retry can send it again. The window is milliseconds wide. Closing it fully needs a "sending" marker committed before the call, plus a check of Twilio's message log or status callback before any resend. That is not implemented here.
- `hashtext(client_id)` is 32-bit, so two clients can (rarely) share a lock slot. That only serializes them. It never breaks correctness.
- Out-of-order protection uses Stripe's `created` (1-second resolution). For anything ambiguous in production, re-fetch the object from the Stripe API.
- Not load-tested. One Postgres instance. No admin UI.

## License

MIT
