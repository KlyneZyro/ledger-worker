-- Job ledger schema. Idempotent: safe to run on every start.
CREATE SCHEMA IF NOT EXISTS ledger;
SET search_path = ledger;

-- Inbox: one row per provider event. The primary key is what makes a
-- redelivered webhook a no-op.
CREATE TABLE IF NOT EXISTS webhook_events (
    provider     text        NOT NULL,
    event_id     text        NOT NULL,
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, event_id)
);

-- Job ledger. idempotency_key is UNIQUE so the same unit of work can never
-- be enqueued twice; status + lease columns drive claim / reclaim.
CREATE TABLE IF NOT EXISTS jobs (
    id                bigserial   PRIMARY KEY,
    idempotency_key   text        NOT NULL UNIQUE,
    client_id         text        NOT NULL,
    kind              text        NOT NULL,
    payload           jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status            text        NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'running', 'done', 'dead')),
    attempts          int         NOT NULL DEFAULT 0,
    max_attempts      int         NOT NULL DEFAULT 8,
    run_after         timestamptz NOT NULL DEFAULT now(),
    lease_owner       text,
    lease_expires_at  timestamptz,
    last_error        text,
    result            jsonb,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz
);
CREATE INDEX IF NOT EXISTS jobs_claimable_idx
    ON jobs (run_after, id) WHERE status IN ('pending', 'running');
CREATE INDEX IF NOT EXISTS jobs_client_idx ON jobs (client_id, status);

CREATE TABLE IF NOT EXISTS sms_opt_outs (
    phone         text        PRIMARY KEY,
    opted_out_at  timestamptz NOT NULL DEFAULT now(),
    keyword       text        NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
    payment_intent_id   text        PRIMARY KEY,
    client_id           text        NOT NULL,
    status              text        NOT NULL,
    amount              bigint,
    amount_refunded     bigint      NOT NULL DEFAULT 0,
    dispute_status      text,
    last_event_created  bigint      NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS subscriptions (
    subscription_id       text        PRIMARY KEY,
    client_id             text        NOT NULL,
    status                text        NOT NULL,
    cancel_at_period_end  boolean     NOT NULL DEFAULT false,
    last_event_created    bigint      NOT NULL DEFAULT 0,
    updated_at            timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS worker_heartbeats (
    worker_id       text        PRIMARY KEY,
    hostname        text        NOT NULL,
    pid             int         NOT NULL,
    started_at      timestamptz NOT NULL DEFAULT now(),
    last_seen       timestamptz NOT NULL DEFAULT now(),
    current_job_id  bigint,
    jobs_done       bigint      NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS alerts (
    id          bigserial   PRIMARY KEY,
    dedupe_key  text        NOT NULL UNIQUE,
    severity    text        NOT NULL,
    message     text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    delivered   boolean     NOT NULL DEFAULT false
);

-- FAKE PROVIDERS ONLY: stands in for the provider's own idempotency store
-- (Stripe / Resend keep one server-side). Lives in the DB so it survives a
-- worker crash, which is what the crash-recovery tests need.
CREATE TABLE IF NOT EXISTS fake_provider_calls (
    idempotency_key  text        PRIMARY KEY,
    provider         text        NOT NULL,
    operation        text        NOT NULL,
    request          jsonb       NOT NULL,
    response         jsonb       NOT NULL,
    replays          int         NOT NULL DEFAULT 0,
    created_at       timestamptz NOT NULL DEFAULT now()
);
