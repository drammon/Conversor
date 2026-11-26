CREATE TABLE IF NOT EXISTS jobs (
    id            TEXT PRIMARY KEY,
    original_name TEXT NOT NULL,
    source_key    TEXT NOT NULL,
    source_url    TEXT NOT NULL,
    source_type   TEXT NOT NULL,
    source_format TEXT NOT NULL,
    target_format TEXT NOT NULL,
    notify_email  TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'PENDENTE',  -- PENDENTE | PROCESSANDO | CONCLUIDO | ERRO
    attempt       INT  NOT NULL DEFAULT 1,
    worker_id     TEXT,
    locked_at     TIMESTAMPTZ,
    result_key    TEXT,
    result_url    TEXT,
    error         TEXT,
    email_sent    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS jobs_created_idx ON jobs (created_at DESC);
