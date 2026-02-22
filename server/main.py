from fastapi import FastAPI
from pydantic import BaseModel
from typing import Any, Dict, List, Optional
from datetime import datetime, timedelta, timezone
import uuid

app = FastAPI()

LEASE_SECONDS = 20
MAX_ATTEMPTS_DEFAULT = 3

# In-memory store for MVP (replace with SQLite later)
JOBS: List[Dict[str, Any]] = []

def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def backoff_seconds(attempt: int) -> int:
    # attempt is 1-based (after increment). 1 -> 5s, 2 -> 15s, 3 -> 45s
    return 5 * (3 ** (attempt - 1))

class JobCreate(BaseModel):
    type: str
    payload: Dict[str, Any] = {}
    priority: int = 0
    run_at: Optional[str] = None
    max_attempts: int = MAX_ATTEMPTS_DEFAULT

class WorkerPoll(BaseModel):
    worker_id: str
    capabilities: Optional[List[str]] = None

class ReportComplete(BaseModel):
    worker_id: str
    lease_token: str
    result: Dict[str, Any] = {}

class ReportFail(BaseModel):
    worker_id: str
    lease_token: str
    error: Dict[str, Any]

@app.post("/jobs")
def create_job(req: JobCreate):
    job_id = str(uuid.uuid4())
    run_at_dt = now_utc() if req.run_at is None else datetime.fromisoformat(req.run_at.replace("Z", "+00:00"))
    JOBS.append({
        "job_id": job_id,
        "type": req.type,
        "payload": req.payload,
        "priority": req.priority,
        "run_at": run_at_dt,
        "status": "queued",
        "attempts": 0,
        "max_attempts": req.max_attempts,
        "leased_by": None,
        "leased_until": None,
        "lease_token": None,
        "last_error": None,
        "created_at": now_utc(),
        "updated_at": now_utc(),
    })
    return {"job_id": job_id}

@app.post("/worker/poll")
def worker_poll(req: WorkerPoll):
    # expire leases
    for j in JOBS:
        if j["status"] == "running" and j["leased_until"] is not None and j["leased_until"] <= now_utc():
            j["status"] = "queued"
            j["leased_by"] = None
            j["leased_until"] = None
            j["lease_token"] = None
            j["updated_at"] = now_utc()

    eligible = []
    for j in JOBS:
        if j["status"] != "queued":
            continue
        if j["run_at"] > now_utc():
            continue
        if req.capabilities and j["type"] not in req.capabilities:
            continue
        eligible.append(j)

    if not eligible:
        return {"job": None}

    eligible.sort(key=lambda x: (-x["priority"], x["created_at"]))
    job = eligible[0]

    token = str(uuid.uuid4())
    job["status"] = "running"
    job["leased_by"] = req.worker_id
    job["leased_until"] = now_utc() + timedelta(seconds=LEASE_SECONDS)
    job["lease_token"] = token
    job["updated_at"] = now_utc()

    return {
        "job": {
            "job_id": job["job_id"],
            "type": job["type"],
            "payload": job["payload"],
            "attempt": job["attempts"] + 1,
            "lease_seconds": LEASE_SECONDS,
            "lease_token": token,
        }
    }

def _find_job(job_id: str) -> Dict[str, Any]:
    for j in JOBS:
        if j["job_id"] == job_id:
            return j
    raise KeyError("job not found")

@app.post("/jobs/{job_id}/complete")
def complete(job_id: str, req: ReportComplete):
    job = _find_job(job_id)
    if job["lease_token"] != req.lease_token or job["leased_by"] != req.worker_id:
        return {"ok": False, "error": "invalid lease"}
    job["status"] = "succeeded"
    job["leased_by"] = None
    job["leased_until"] = None
    job["lease_token"] = None
    job["updated_at"] = now_utc()
    return {"ok": True}

@app.post("/jobs/{job_id}/fail")
def fail(job_id: str, req: ReportFail):
    job = _find_job(job_id)
    if job["lease_token"] != req.lease_token or job["leased_by"] != req.worker_id:
        return {"ok": False, "error": "invalid lease"}

    job["attempts"] += 1
    job["last_error"] = req.error

    if job["attempts"] >= job["max_attempts"]:
        job["status"] = "dead"
        job["run_at"] = now_utc()
    else:
        job["status"] = "queued"
        delay = backoff_seconds(job["attempts"])
        job["run_at"] = now_utc() + timedelta(seconds=delay)

    job["leased_by"] = None
    job["leased_until"] = None
    job["lease_token"] = None
    job["updated_at"] = now_utc()

    return {"ok": True, "attempts": job["attempts"], "status": job["status"]}

@app.get("/jobs")
def list_jobs():
    def ser(j: Dict[str, Any]) -> Dict[str, Any]:
        return {
            **j,
            "run_at": j["run_at"].isoformat(),
            "leased_until": j["leased_until"].isoformat() if j["leased_until"] else None,
            "created_at": j["created_at"].isoformat(),
            "updated_at": j["updated_at"].isoformat(),
        }
    return {"items": [ser(j) for j in JOBS]}

