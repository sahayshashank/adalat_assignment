"""Settings shared by the API, the worker and the tests. All read from env vars."""
import os

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://adalat:adalat@localhost:5432/adalat")
ML_BASE_URL = os.getenv("ML_BASE_URL", "http://localhost:8080")

# Hard limit imposed by the ML service, shared across all instances.
# schema.sql creates this many rows in ml_slots; change both together.
ML_MAX_CONCURRENCY = int(os.getenv("ML_MAX_CONCURRENCY", "10"))

# Input validation.
MAX_UPLOAD_BYTES = int(os.getenv("MAX_UPLOAD_BYTES", str(20 * 1024 * 1024)))
MAX_PAGES = int(os.getenv("MAX_PAGES", "100"))

# Seconds the synchronous OCR call may take (waiting for a slot + the ML call) before 504.
OCR_TIMEOUT_S = float(os.getenv("OCR_TIMEOUT_S", "60"))

# Shared ML slots. Background jobs may use only the first (max - reserved) slots, so
# `reserved` slots are always left for the synchronous OCR call a user is waiting on.
ML_RESERVED_SYNC_SLOTS = int(os.getenv("ML_RESERVED_SYNC_SLOTS", "2"))
# A held slot's lease; renewed while the call runs. If the holder crashes, it frees itself.
ML_SLOT_LEASE_S = float(os.getenv("ML_SLOT_LEASE_S", "30"))
# Per-call HTTP timeout for background calls (index, summarize, delete).
ML_CALL_TIMEOUT_S = float(os.getenv("ML_CALL_TIMEOUT_S", "120"))
# In-call retries on 429 / 5xx / connection errors before giving up to the caller.
ML_MAX_ATTEMPTS = int(os.getenv("ML_MAX_ATTEMPTS", "4"))

# Worker.
WORKER_CONCURRENCY = int(os.getenv("WORKER_CONCURRENCY", "8"))   # jobs run at once per worker process
JOB_LEASE_S = float(os.getenv("JOB_LEASE_S", "30"))               # renewed while the job runs
JOB_RETRY_BASE_S = float(os.getenv("JOB_RETRY_BASE_S", "2"))      # backoff: base * 2^(attempt-1)
JOB_RETRY_MAX_S = float(os.getenv("JOB_RETRY_MAX_S", "60"))
JOB_POLL_S = float(os.getenv("JOB_POLL_S", "1"))                  # fallback when no NOTIFY arrives
SWEEP_INTERVAL_S = float(os.getenv("SWEEP_INTERVAL_S", "5"))

# Chat.
CHAT_HISTORY_MESSAGES = int(os.getenv("CHAT_HISTORY_MESSAGES", "20"))   # earlier messages sent as context
CHAT_FLUSH_INTERVAL_S = float(os.getenv("CHAT_FLUSH_INTERVAL_S", "0.5"))  # how often partial answers are saved
