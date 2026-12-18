-- Database schema. Postgres runs this file once, when it starts with an empty data
-- directory (docker-compose mounts it into /docker-entrypoint-initdb.d).
-- After changing it, reset the database: docker compose down -v

-- Documents and their pipeline state (assignment §3.2).
CREATE TABLE documents (
    id              uuid PRIMARY KEY,
    filename        text        NOT NULL,
    content_type    text        NOT NULL,
    size_bytes      bigint      NOT NULL,
    page_count      int,
    status          text        NOT NULL CHECK (status IN (
                        'UPLOADING', 'UPLOAD_FAILED',
                        'OCR_IN_PROGRESS', 'OCR_FAILED', 'OCR_COMPLETED',
                        'INDEXING_IN_PROGRESS', 'INDEXING_FAILED', 'INDEXING_COMPLETED',
                        'SUMMARIZING', 'SUMMARY_FAILED', 'COMPLETED')),
    error           text,                       -- human-readable error of the failed stage
    ocr_text        text,
    index_metadata  jsonb,
    summary         text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
-- Keyset pagination: newest first.
CREATE INDEX documents_created_idx ON documents (created_at DESC, id DESC);

-- Durable background job queue. Workers claim with FOR UPDATE SKIP LOCKED and hold a lease;
-- a job whose lease expired (worker crashed) is claimable again.
-- No FK on document_id: an ml_delete job must outlive its document row.
CREATE TABLE jobs (
    id              bigserial PRIMARY KEY,
    document_id     uuid        NOT NULL,
    kind            text        NOT NULL CHECK (kind IN ('index', 'summarize', 'ml_delete')),
    status          text        NOT NULL DEFAULT 'queued'
                                CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    attempts        int         NOT NULL DEFAULT 0,
    max_attempts    int         NOT NULL DEFAULT 5,
    run_after       timestamptz NOT NULL DEFAULT now(),   -- backoff: not claimable before this
    locked_by       text,
    locked_until    timestamptz,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
-- At most one live job per (document, kind): enqueueing twice is a no-op (idempotency).
CREATE UNIQUE INDEX jobs_one_live_per_kind ON jobs (document_id, kind)
    WHERE status IN ('queued', 'running');
CREATE INDEX jobs_claimable_idx ON jobs (run_after) WHERE status = 'queued';
CREATE INDEX jobs_running_lease_idx ON jobs (locked_until) WHERE status = 'running';

-- The ML service's 10 concurrent slots, shared by every API and worker instance.
-- A slot is held by writing a lease; an expired lease (holder crashed) frees it.
-- The row count must match ML_MAX_CONCURRENCY (default 10).
CREATE TABLE ml_slots (
    slot            int PRIMARY KEY,
    holder          text,
    purpose         text,                       -- e.g. 'ocr:<doc_id>', for debugging
    lease_until     timestamptz
);
INSERT INTO ml_slots (slot) SELECT generate_series(1, 10);

-- Chat (assignment §3.3). One session links to one document.
CREATE TABLE sessions (
    id              uuid PRIMARY KEY,
    document_id     uuid        NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sessions_document_idx ON sessions (document_id);

CREATE TABLE messages (
    id              uuid PRIMARY KEY,
    session_id      uuid        NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    role            text        NOT NULL CHECK (role IN ('user', 'assistant')),
    content         text        NOT NULL DEFAULT '',
    -- assistant messages: 'streaming' while generating, then 'complete', 'incomplete'
    -- (client disconnected; partial text kept) or 'failed' (ML error; see error).
    status          text        NOT NULL DEFAULT 'complete'
                                CHECK (status IN ('streaming', 'complete', 'incomplete', 'failed')),
    error           text,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Keyset pagination: oldest first within a session.
CREATE INDEX messages_session_idx ON messages (session_id, created_at, id);

