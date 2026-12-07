CREATE SCHEMA IF NOT EXISTS cascadeguard;

CREATE TABLE IF NOT EXISTS cascadeguard.runs (
    run_id uuid PRIMARY KEY,
    scenario text NOT NULL CHECK (scenario IN ('unsafe', 'protected', 'drop', 'no-checkpoint')),
    worker_mode text NOT NULL CHECK (
        worker_mode = CASE WHEN scenario = 'no-checkpoint' THEN 'protected' ELSE scenario END
    ),
    queue_backend text NOT NULL CHECK (queue_backend IN ('local', 'aws')),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    operation_id uuid NOT NULL,
    customer_id text NOT NULL,
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    UNIQUE (run_id, worker_mode)
);

CREATE TABLE IF NOT EXISTS cascadeguard.attempts (
    attempt_id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES cascadeguard.runs,
    message_id text NOT NULL,
    operation_id uuid NOT NULL,
    worker_pid integer NOT NULL CHECK (worker_pid > 0),
    phase text NOT NULL CHECK (phase IN ('first', 'replacement')),
    receive_count integer NOT NULL CHECK (receive_count > 0),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    queue_sent_at timestamptz,
    queue_first_received_at timestamptz,
    receive_request_id text,
    disposition text CHECK (disposition IN ('inserted', 'duplicate', 'conflict', 'dropped')),
    acknowledged_at timestamptz,
    delete_request_id text,
    UNIQUE (run_id, attempt_id)
);
CREATE INDEX IF NOT EXISTS attempts_by_run ON cascadeguard.attempts (run_id, received_at);

CREATE TABLE IF NOT EXISTS cascadeguard.effects (
    effect_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid NOT NULL,
    worker_mode text NOT NULL CHECK (worker_mode IN ('unsafe', 'protected')),
    attempt_id uuid NOT NULL UNIQUE,
    operation_id uuid NOT NULL,
    customer_id text NOT NULL,
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    FOREIGN KEY (run_id, worker_mode) REFERENCES cascadeguard.runs (run_id, worker_mode),
    FOREIGN KEY (run_id, attempt_id) REFERENCES cascadeguard.attempts (run_id, attempt_id)
);
CREATE INDEX IF NOT EXISTS effects_by_run ON cascadeguard.effects (run_id);
CREATE UNIQUE INDEX IF NOT EXISTS protected_effect_key
    ON cascadeguard.effects (run_id, operation_id) WHERE worker_mode = 'protected';

CREATE TABLE IF NOT EXISTS cascadeguard.events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES cascadeguard.runs,
    at timestamptz NOT NULL DEFAULT clock_timestamp(),
    kind text NOT NULL,
    source text NOT NULL CHECK (source IN ('supervisor', 'worker', 'postgres', 'local_queue', 'aws_sqs')),
    attempt_id uuid,
    details jsonb NOT NULL DEFAULT '{}',
    FOREIGN KEY (run_id, attempt_id) REFERENCES cascadeguard.attempts (run_id, attempt_id)
);
CREATE INDEX IF NOT EXISTS events_by_run ON cascadeguard.events (run_id, event_id);

CREATE TABLE IF NOT EXISTS cascadeguard.reports (
    run_id uuid PRIMARY KEY REFERENCES cascadeguard.runs,
    finished_at timestamptz NOT NULL,
    report jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS reports_by_time ON cascadeguard.reports (finished_at DESC, run_id);

-- The local transport models visibility and per-receive receipts in its own table.
-- No AWS receipts are stored in PostgreSQL.
CREATE TABLE IF NOT EXISTS cascadeguard.local_messages (
    message_id uuid PRIMARY KEY,
    run_id uuid NOT NULL UNIQUE REFERENCES cascadeguard.runs,
    body text NOT NULL,
    sent_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    first_received_at timestamptz,
    visible_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    receive_count integer NOT NULL DEFAULT 0 CHECK (receive_count >= 0),
    receipt_token uuid
);
