# Adalat AI: document pipeline orchestrator

This service accepts legal PDFs, runs them through OCR, indexing and summarization on a
rate-limited ML service, and then lets users chat with each document over SSE.

```
                       ┌──────────────────────────── Postgres ────────────────────────────┐
                       │     documents · jobs · ml_slots · sessions · messages             │
                       └───────▲───────────────────────▲──────────────────────────────────┘
                               │                       │ claim jobs
client ──HTTP/SSE──▶  api (FastAPI)            worker × N (asyncio)
                       │  upload + sync OCR       index → summarize
                       │  chat (SSE)              ml_delete, sweeper
                       │                               │
                       └────── ML calls (via shared slot limiter: ≤ 10) ──▶ mock-ml
```

## Running it

You need Docker with Compose v2.

```bash
docker compose up --build          # api :8000, mock ML :8080, Postgres :5432, 2 workers
```

Interactive API docs (OpenAPI) are at http://localhost:8000/docs.

**Tests** run with one command against the running stack. The command also starts the
stack if it isn't running.

```bash
docker compose run --rm --build tests                                       # all tests
docker compose run --rm --build tests pytest -v tests/test_integration.py   # just the integration test
```

To run the tests from your machine instead, start the stack, then:

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
```

A quick manual tour:

```bash
curl -F file=@contract.pdf localhost:8000/api/v1/documents/ocr        # → 201, status OCR_COMPLETED
curl localhost:8000/api/v1/documents/<id>                             # poll until COMPLETED
curl -XPOST localhost:8000/api/v1/sessions -H 'content-type: application/json' -d '{"document_id":"<id>"}'
curl -N localhost:8000/api/v1/sessions/<sid>/messages -H 'content-type: application/json' \
     -d '{"content":"What are the termination clauses?"}'
```

## API

The base path is `/api/v1`. Responses are JSON unless marked SSE. Errors use the body
`{"detail": "..."}`.

### `POST /documents/ocr`
This is a multipart upload with one field, `file`. The request blocks until OCR finishes.
Indexing and summarization then continue in the background.

Validation happens before any ML call:

| Condition | Status |
|---|---|
| `file` missing | `400` |
| Not a PDF (checked by the `%PDF-` magic bytes, not the filename) or unreadable | `400` |
| Larger than 20 MB (rejected from `Content-Length` before the body is read, then checked exactly) | `413` |
| More than 100 pages | `422` |
| ML service failed during OCR (after retries) | `502` |
| OCR didn't finish within `OCR_TIMEOUT_S` (including waiting for ML capacity) | `504` |

`201` returns the document (see below) with `status: "OCR_COMPLETED"`. A `502` or `504`
returns `{"detail", "document"}`, where the document is in `OCR_FAILED` with its error.

### `GET /documents/{id}`
```json
{
  "id": "6f1c…", "filename": "contract.pdf", "content_type": "application/pdf",
  "size_bytes": 48211, "page_count": 12,
  "status": "COMPLETED", "error": null,
  "summary": "…", "index": {"index_id": "idx_…", "chunks": 4},
  "ocr_text": null, "created_at": "…", "updated_at": "…"
}
```
`?include_text=true` fills `ocr_text`. A document in a failed state keeps `status` (for
example `INDEXING_FAILED`) and a readable `error`, plus whatever earlier stages produced.
An unknown id returns `404`.

### `GET /documents?limit=20&cursor=…`
Lists documents, newest first: `{"items": [Document…], "next_cursor": "…" | null}`.
`limit` ranges from 1 to 100. The cursor is an opaque keyset over `(created_at, id)`, so
pages stay stable while new documents arrive. A malformed cursor returns `400`.

### `DELETE /documents/{id}`
Returns `202 {"id", "deleted": true, "ml_cleanup": "queued"}`. The document, its sessions
and its messages are deleted immediately, in one transaction. The ML-side data is deleted
by a background job, which is retried until it succeeds. An unknown id returns `404`.

### `POST /sessions`
Takes `{"document_id"}` and returns `201 {"id", "document_id", "created_at"}`, or `404`
if the document doesn't exist. A session can be created while the document is still
processing.

### `POST /sessions/{id}/messages` (SSE)
Takes `{"content": "question"}`, 1–4000 characters. It returns `404` for an unknown
session and `422` unless the document is `COMPLETED`. Otherwise it returns
`200 text/event-stream`:

```
event: start   data: {"user_message_id": "…", "assistant_message_id": "…"}
event: token   data: {"text": "The"}           (repeated)
event: done    data: {"message_id": "…"}        answer stored
event: error   data: {"message": "…", "message_id": "…"}   stream failed; partial answer stored
```
The question is stored before streaming starts, and the full answer is stored when the
stream completes.

### `GET /sessions/{id}/messages?limit=50&cursor=…`
Returns the history oldest first: `{"items": [{"id", "role", "content", "status", "error",
"created_at"}], "next_cursor"}`.
- `status` is `complete` for user messages.
- For assistant messages it is `streaming`, `complete`, `incomplete` or `failed`.
- A `streaming` message shows the answer so far.

### Document status machine
```
UPLOADING → OCR_IN_PROGRESS → OCR_COMPLETED → INDEXING_IN_PROGRESS → INDEXING_COMPLETED → SUMMARIZING → COMPLETED
    ↓              ↓                                   ↓                                        ↓
UPLOAD_FAILED  OCR_FAILED                       INDEXING_FAILED                          SUMMARY_FAILED
```
Every transition is a compare-and-set (`UPDATE … WHERE status = <expected>`), checked
against the allowed transitions in [core/status.py](core/status.py). Two processes therefore
can't both advance a document, and a deleted document can't be revived.

## The mock ML service

The mock is in [mock_ml/main.py](mock_ml/main.py), on port 8080. It behaves like the real
constraint: at most **10 concurrent requests** across `/ocr`, `/index`, `/summarize` and
`DELETE /documents/{id}`. Any excess gets `429` with `Retry-After`; `/chat` is exempt.
Every call takes time, so concurrency is real.

| Call | Body | Response |
|---|---|---|
| `POST /ocr` | multipart `file`, `document_id` | `{text, pages}` |
| `POST /index` | `{document_id, text}` | `{index_id, chunks}` (upsert, idempotent) |
| `POST /summarize` | `{document_id}` | `{summary}` |
| `POST /chat` | `{document_id, question, history}` | SSE `token`… then `done` or `error` |
| `DELETE /documents/{id}` | | `{deleted}` (idempotent) |

The tests use an admin API:
- `GET /admin/stats` reports peak in-flight requests, requests and `429`s per endpoint.
- `POST /admin/faults` injects `error`, `delay` or `stream_error` for the next N calls.
- `POST /admin/config` changes the simulated latency.
- `POST /admin/reset` clears stats, faults and stored data.

## Design decisions

### Language and stack: Python 3.15, FastAPI, Postgres, no Redis
- **Async throughout:** the hard parts are concurrency (many slow ML calls, long-lived SSE
  streams), and asyncio handles them cheaply.
- **FastAPI** gives native streaming responses, request validation and OpenAPI docs.
- **Postgres is the only infrastructure.** It is the source of truth, the job queue
  (`SKIP LOCKED`), the global ML limiter (lease rows) and the wake-up channel
  (`LISTEN/NOTIFY`).
- Using one system means one thing to operate and one transactional boundary. A status
  change and the job that follows it commit together, which a separate broker can't
  guarantee without an outbox.
- **Redis is the planned next step at scale** (see Trade-offs).

### 1. Never overloading the ML service (§2)
The limit is global, not per process. Every API and worker instance shares the 10 slots in
the `ml_slots` table ([core/slots.py](core/slots.py)):

- **Acquire a slot:** update the first free or expired row, chosen with
  `FOR UPDATE SKIP LOCKED`, to write a lease. Instances never block each other, and a slot
  can only be held by one caller at a time.
- **Crash safety:** a heartbeat extends the lease while the call runs. If the process dies,
  the lease expires (after 30 s) and the slot frees itself.
- **Priority for waiting users:** background jobs may use only slots 1–8, while the
  synchronous OCR call may use all 10. Two slots are therefore always available to someone
  waiting on an upload, however large the indexing backlog. The number reserved is
  `ML_RESERVED_SYNC_SLOTS`.
- **Progress when demand exceeds capacity:** excess work waits for a slot (with backoff and
  jitter) instead of failing. Background work sits in the durable queue. A synchronous
  upload waits up to `OCR_TIMEOUT_S` and then gets a clean `504`.
- **Defence in depth:** the ML client ([core/ml_client.py](core/ml_client.py)) still handles
  `429` from the ML service (for example because another client shares it). It retries
  `429`, `5xx` and connection errors with exponential backoff, honouring `Retry-After`. It
  **releases the slot while backing off**, so a failing call doesn't hold capacity.
  Permanent `4xx` errors are not retried.

The integration test shows both halves:
- 25 simultaneous uploads all complete, with the ML service's peak concurrency at 10 or
  below and **zero** `429`s.
- When another client fills the ML service, our call receives `429`s, backs off, and
  succeeds.

### 2. Background pipeline: a durable job queue
On `OCR_COMPLETED`, the API writes the OCR result **and** an `index` job in one transaction.
Indexing does the same for `summarize`. A stage can't complete without queueing the next.

Workers ([worker/](worker/)) claim jobs with `FOR UPDATE SKIP LOCKED` and hold a renewable
lease. They wake instantly on `NOTIFY` and poll every second as a fallback.
- `attempts` is counted when a job is claimed.
- Every job update checks `locked_by`, so a worker that lost its lease can't overwrite the
  new owner.
- **Retryable failures** are rescheduled with exponential backoff (2 s, 4 s, … up to 60 s).
  The document stays in its in-progress state.
- **Permanent failures, or exhausted attempts,** put the document into the stage's failed
  state with a readable error, in the same transaction as the job is marked failed.
- **Handlers are idempotent.** They first check where the document actually is, so
  re-running after a crash is safe. The ML index call is an upsert keyed by document id.

### 3. State tracking and recovery (§5)
| What goes wrong | What happens |
|---|---|
| A worker crashes mid-indexing | Its job lease expires and another worker claims it. The document is still `INDEXING_IN_PROGRESS`, and the handler resumes. Verified manually with `docker kill`. |
| A worker is stopped (deploy) | On `SIGTERM` it returns running jobs to the queue immediately, without counting the attempt. |
| An API process dies during synchronous OCR | The client got no response. The worker's sweeper marks documents stuck in `UPLOADING` or `OCR_IN_PROGRESS` past the OCR timeout as `UPLOAD_FAILED` or `OCR_FAILED`, with "please upload again". |
| A process dies while holding an ML slot | The slot's lease expires and the slot is reused. |
| A document is mid-pipeline with no live job (should never happen) | The sweeper re-queues the job, as a safety net. |
| The user refreshes during processing | Status lives in Postgres, so `GET /documents/{id}` shows the current state. |
| The user refreshes or disconnects during a chat answer | Generation is decoupled from the HTTP connection (below). The answer finishes and is stored, and history shows it, partially while it streams. |
| The API dies mid-answer | On graceful shutdown, open answers finish within the grace period, and anything cut off is stored as `incomplete`. After a hard kill, the sweeper marks `streaming` messages older than 3 minutes as `incomplete`, keeping the partial text. |
| A stage fails | The document goes to `*_FAILED` with the error and stays fully queryable, with earlier results (OCR text, index) kept. |

### 4. Idempotency
- **Pipeline:** a partial unique index allows only one queued or running job per
  (document, stage), so enqueuing twice is a no-op. Status changes are compare-and-set,
  and ML index and delete calls are idempotent upserts and deletes.
- **Delete:** a document is deleted in a single transaction. ML cleanup is a retried job.
  If a worker finishes indexing a document that was deleted meanwhile, it queues another
  cleanup, so the ML side doesn't keep orphaned data.

### 5. Horizontal scalability
- The API and workers are stateless. All coordination goes through Postgres: the queue,
  the slots and the leases.
- Compose runs **two worker replicas** to show this. Add API replicas behind a load
  balancer the same way.
- Capacity is bounded by the ML service, not by our instance count. Adding instances
  doesn't increase ML load, because the 10 slots are global.

### 6. Chat
- The question and an empty assistant message (`streaming`) are committed before the
  stream opens.
- A background task reads the ML stream, forwards tokens through a queue to the SSE
  response, and saves the partial answer every 0.5 s. The final text is stored as
  `complete`, or `failed` with the error.
- Up to the last 20 completed messages are sent as context.
- Chat doesn't use ML slots, as §2 allows.

## Trade-offs and what I'd do next
- **Slot waiting polls** with backoff (50–500 ms) instead of being notified when a slot
  frees. That is simple and fine at this scale. Next I'd send `NOTIFY` on release, or move
  the limiter to Redis if the `ml_slots` rows become a contention point under very high
  request rates.
- **No fairness** between background jobs beyond first-come order. One user uploading 500
  documents delays everyone else's indexing; reserved slots protect only uploads. I'd add
  per-tenant fair queueing.
- **The uploaded file isn't kept** (the assignment allows this). As a result, an
  interrupted OCR can't be resumed, and the user must re-upload. In production I'd store
  the PDF in object storage during `UPLOADING`. This is also why `UPLOAD_FAILED` is only
  reached through the sweeper today.
- **No retry endpoint for failed documents.** The status machine already allows
  `INDEXING_FAILED → INDEXING_IN_PROGRESS` and `SUMMARY_FAILED → SUMMARIZING`, and the
  handlers support it. A `POST /documents/{id}/retry` would only need to enqueue the job.
- **No duplicate detection.** Storing a hash of each upload would let identical files
  skip OCR.
- **Chat history is truncated by message count, not tokens.** A real model needs
  token-aware truncation or summarization of older turns.
- **Concurrent questions in one session** are both answered and stored in arrival order.
  A UI would normally serialize them.
- **Observability:** I'd add structured logs with document and job ids (partly there),
  metrics (queue depth, slot wait time, `429` rate, stage latency), and tracing.
- **No client idempotency keys.** A client that retries an upload after a network error
  gets a second document. Next I'd accept an `Idempotency-Key` header on the POST
  endpoints: store the key with a hash of the request, replay the stored response on a
  retry, and return `409` while the first request is still running.
- **A job that crashes its worker every time is retried forever.** Attempts are counted
  when a job is claimed, but a job whose lease expired is claimed again without checking
  them. The claim should skip such jobs and the sweeper should mark them failed.
- **No migration tool.** Postgres applies [schema.sql](schema.sql) when it first starts
  with an empty database, so a schema change means `docker compose down -v`. A real
  deployment needs versioned migrations (for example Alembic).

### Supporting multi-document sessions
- Replace `sessions.document_id` with a `session_documents(session_id, document_id)` join
  table.
- Require every linked document to be `COMPLETED` before chatting.
- Send the list of document ids to the ML chat call, which would retrieve across their
  indexes and cite which document each passage came from.
- Deleting a document would remove it from its sessions, rather than deleting sessions
  that still have other documents.

## Configuration
These environment variables are read in [core/config.py](core/config.py):

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgresql://adalat:adalat@localhost:5432/adalat` | Postgres |
| `ML_BASE_URL` | `http://localhost:8080` | ML service |
| `ML_MAX_CONCURRENCY` | `10` | ML concurrency limit. [schema.sql](schema.sql) creates this many `ml_slots` rows, so change both together |
| `ML_RESERVED_SYNC_SLOTS` | `2` | Slots background jobs may not use |
| `ML_SLOT_LEASE_S` | `30` | Slot lease, renewed while held |
| `ML_MAX_ATTEMPTS` | `4` | Retries within one ML call |
| `ML_CALL_TIMEOUT_S` | `120` | Timeout of background ML calls |
| `OCR_TIMEOUT_S` | `60` | Synchronous upload budget (then `504`) |
| `MAX_UPLOAD_BYTES` / `MAX_PAGES` | 20 MB / `100` | Validation limits |
| `WORKER_CONCURRENCY` | `8` | Job loops per worker process |
| `JOB_LEASE_S` | `30` | Job lease, renewed while running |
| `JOB_RETRY_BASE_S` / `JOB_RETRY_MAX_S` | `2` / `60` | Job retry backoff |
| `JOB_POLL_S` | `1` | How often idle workers poll if no `NOTIFY` arrives |
| `SWEEP_INTERVAL_S` | `5` | Recovery sweeper interval |
| `CHAT_HISTORY_MESSAGES` | `20` | Earlier messages sent as context |
| `CHAT_FLUSH_INTERVAL_S` | `0.5` | How often a streaming answer is saved |

## Project layout
```
api/            FastAPI app: documents.py, sessions.py, chat.py (SSE), validation, pagination
worker/         main.py (job loops, NOTIFY listener, sweeper), queue.py (claim/lease/retry), stages.py
core/           config, db (connection pool), status machine, documents (CAS + enqueue),
                slots (global ML limiter), ml_client (retries, error mapping, chat stream)
mock_ml/        mock ML service with real 429s and fault injection
schema.sql      database schema, applied by Postgres on first start
tests/          test_integration.py (the required end-to-end test), test_api.py
```

## Tests
- **[tests/test_integration.py](tests/test_integration.py)** is the required test. It runs
  the full pipeline under load (25 concurrent uploads, peak at most 10, no `429`s). It then
  covers a transient indexing error recovered by the job queue, a hard OCR failure (`502`,
  `OCR_FAILED`) followed by a successful re-upload, `429`s from a saturated ML service
  recovered by backoff, chat over SSE with stored history, and delete with ML-side cleanup.
- **[tests/test_api.py](tests/test_api.py)** covers what the integration test doesn't:
  the validation codes (and that they never reach the ML service), `404`s, list
  pagination, and `422` for chat on a document that isn't `COMPLETED`.

All tests run against the real Postgres and mock service, not mocks of them.
