# Distributed Task Scheduler

A simple job queue: API server hands out jobs; workers poll, run them, and report success or failure.

## Run

**1. Install dependencies**
```bash
pip install fastapi uvicorn pydantic httpx
```

**2. Start the server** (from project root)
```bash
uvicorn server.main:app --reload --host 127.0.0.1 --port 8000
```

**3. Start one or more workers**
```bash
python worker/worker.py --id worker-1
# optional: --server http://127.0.0.1:8000
```

**4. Create jobs** (e.g. with curl)
```bash
curl -X POST http://127.0.0.1:8000/jobs -H "Content-Type: application/json" -d "{\"type\": \"sleep\", \"payload\": {\"seconds\": 2}}"
curl -X POST http://127.0.0.1:8000/jobs -H "Content-Type: application/json" -d "{\"type\": \"flaky\", \"payload\": {\"fail_prob\": 0.2}}"
```

## Output

- **Server**: Serves on `http://127.0.0.1:8000`. Docs at `http://127.0.0.1:8000/docs`.
- **Worker**: Prints `[worker_id] succeeded job_id (type)` or `[worker_id] failed job_id (type): error`.
- **Create job**: Returns `{"job_id": "uuid"}`.
- **GET /jobs**: Returns `{"items": [...]}` with all jobs (queued, running, succeeded, dead).

## API

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/jobs` | Create job (`type`, `payload`, optional `priority`, `run_at`, `max_attempts`) |
| GET | `/jobs` | List all jobs |
| POST | `/worker/poll` | Worker polls for one job (`worker_id`, optional `capabilities`) |
| POST | `/jobs/{id}/complete` | Worker reports success (`worker_id`, `lease_token`, `result`) |
| POST | `/jobs/{id}/fail` | Worker reports failure (`worker_id`, `lease_token`, `error`) |

Job types the sample worker supports: **sleep** (payload `seconds`), **flaky** (payload `fail_prob`, may fail for testing retries).

## Main functions

- **server/main.py**: `create_job`, `worker_poll`, `complete`, `fail`, `list_jobs` — HTTP handlers; `backoff_seconds` for retry delay.
- **server/db.py**: DB layer (SQLite) — `init_db`, `get_db`, `create_job`, `get_job`, `update_job`, `get_eligible_jobs`, `get_all_jobs`, `expire_leases`, `update_worker_heartbeat`, `get_workers`, `get_job_metrics`. *(Current server uses in-memory store in main.py.)*
- **worker/worker.py**: `run_sleep`, `run_flaky` — task handlers; `main()` — poll loop that claims jobs, runs handler, then completes or fails.
