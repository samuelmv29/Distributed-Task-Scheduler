import sqlite3
import json
from typing import Any, Dict, List, Optional
from datetime import datetime, timezone
from contextlib import contextmanager

DB_PATH = "scheduler.db"

def init_db():
    """Initialize the database with required tables."""
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                payload TEXT NOT NULL,
                priority INTEGER NOT NULL DEFAULT 0,
                run_at TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 3,
                leased_by TEXT,
                leased_until TEXT,
                lease_token TEXT,
                last_error TEXT,
                result TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                completed_at TEXT
            )
        """)
        
        conn.execute("""
            CREATE TABLE IF NOT EXISTS workers (
                worker_id TEXT PRIMARY KEY,
                last_seen TEXT NOT NULL,
                capabilities TEXT
            )
        """)
        
        conn.commit()

@contextmanager
def get_db():
    """Context manager for database connections."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def datetime_to_str(dt: Optional[datetime]) -> Optional[str]:
    """Convert datetime to ISO string."""
    return dt.isoformat() if dt else None

def str_to_datetime(s: Optional[str]) -> Optional[datetime]:
    """Convert ISO string to datetime."""
    if s is None:
        return None
    return datetime.fromisoformat(s.replace("Z", "+00:00"))

def create_job(job_data: Dict[str, Any]) -> str:
    """Create a new job in the database."""
    with get_db() as conn:
        conn.execute("""
            INSERT INTO jobs (
                job_id, type, payload, priority, run_at, status,
                attempts, max_attempts, leased_by, leased_until,
                lease_token, last_error, result, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            job_data["job_id"],
            job_data["type"],
            json.dumps(job_data["payload"]),
            job_data["priority"],
            datetime_to_str(job_data["run_at"]),
            job_data["status"],
            job_data["attempts"],
            job_data["max_attempts"],
            job_data.get("leased_by"),
            datetime_to_str(job_data.get("leased_until")),
            job_data.get("lease_token"),
            json.dumps(job_data["last_error"]) if job_data.get("last_error") else None,
            json.dumps(job_data.get("result")) if job_data.get("result") else None,
            datetime_to_str(job_data["created_at"]),
            datetime_to_str(job_data["updated_at"]),
        ))
    return job_data["job_id"]

def get_job(job_id: str) -> Optional[Dict[str, Any]]:
    """Get a job by ID."""
    with get_db() as conn:
        row = conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            return None
        return _row_to_job_dict(row)

def update_job(job_id: str, updates: Dict[str, Any]):
    """Update a job in the database."""
    with get_db() as conn:
        set_clauses = []
        values = []
        
        for key, value in updates.items():
            if key in ["run_at", "leased_until", "created_at", "updated_at", "completed_at"]:
                value = datetime_to_str(value) if value else None
            elif key in ["payload", "last_error", "result"]:
                value = json.dumps(value) if value else None
            
            set_clauses.append(f"{key} = ?")
            values.append(value)
        
        set_clauses.append("updated_at = ?")
        values.append(datetime_to_str(datetime.now(timezone.utc)))
        values.append(job_id)
        
        conn.execute(
            f"UPDATE jobs SET {', '.join(set_clauses)} WHERE job_id = ?",
            values
        )

def get_eligible_jobs(capabilities: Optional[List[str]] = None, now: datetime = None) -> List[Dict[str, Any]]:
    """Get eligible jobs for polling."""
    if now is None:
        now = datetime.now(timezone.utc)
    
    with get_db() as conn:
        query = """
            SELECT * FROM jobs
            WHERE status = 'queued'
            AND run_at <= ?
        """
        params = [datetime_to_str(now)]
        
        if capabilities:
            placeholders = ','.join('?' * len(capabilities))
            query += f" AND type IN ({placeholders})"
            params.extend(capabilities)
        
        query += " ORDER BY priority DESC, created_at ASC"
        
        rows = conn.execute(query, params).fetchall()
        return [_row_to_job_dict(row) for row in rows]

def get_all_jobs() -> List[Dict[str, Any]]:
    """Get all jobs."""
    with get_db() as conn:
        rows = conn.execute("SELECT * FROM jobs ORDER BY created_at DESC").fetchall()
        return [_row_to_job_dict(row) for row in rows]

def expire_leases(now: datetime):
    """Expire old leases."""
    with get_db() as conn:
        conn.execute("""
            UPDATE jobs
            SET status = 'queued',
                leased_by = NULL,
                leased_until = NULL,
                lease_token = NULL,
                updated_at = ?
            WHERE status = 'running'
            AND leased_until IS NOT NULL
            AND leased_until <= ?
        """, (datetime_to_str(now), datetime_to_str(now)))

def _row_to_job_dict(row: sqlite3.Row) -> Dict[str, Any]:
    """Convert a database row to a job dictionary."""
    return {
        "job_id": row["job_id"],
        "type": row["type"],
        "payload": json.loads(row["payload"]),
        "priority": row["priority"],
        "run_at": str_to_datetime(row["run_at"]),
        "status": row["status"],
        "attempts": row["attempts"],
        "max_attempts": row["max_attempts"],
        "leased_by": row["leased_by"],
        "leased_until": str_to_datetime(row["leased_until"]),
        "lease_token": row["lease_token"],
        "last_error": json.loads(row["last_error"]) if row["last_error"] else None,
        "result": json.loads(row["result"]) if row["result"] else None,
        "created_at": str_to_datetime(row["created_at"]),
        "updated_at": str_to_datetime(row["updated_at"]),
        "completed_at": str_to_datetime(row["completed_at"]) if row["completed_at"] else None,
    }

# Worker management
def update_worker_heartbeat(worker_id: str, capabilities: Optional[List[str]] = None):
    """Update worker heartbeat."""
    now = datetime.now(timezone.utc)
    with get_db() as conn:
        conn.execute("""
            INSERT INTO workers (worker_id, last_seen, capabilities)
            VALUES (?, ?, ?)
            ON CONFLICT(worker_id) DO UPDATE SET
                last_seen = ?,
                capabilities = ?
        """, (
            worker_id,
            datetime_to_str(now),
            json.dumps(capabilities) if capabilities else None,
            datetime_to_str(now),
            json.dumps(capabilities) if capabilities else None,
        ))

def get_workers(stale_seconds: int = 60) -> List[Dict[str, Any]]:
    """Get all workers, marking stale ones."""
    now = datetime.now(timezone.utc)
    stale_threshold = now.timestamp() - stale_seconds
    
    with get_db() as conn:
        rows = conn.execute("SELECT * FROM workers").fetchall()
        workers = []
        for row in rows:
            last_seen = str_to_datetime(row["last_seen"])
            is_stale = last_seen.timestamp() < stale_threshold if last_seen else True
            workers.append({
                "worker_id": row["worker_id"],
                "last_seen": datetime_to_str(last_seen),
                "capabilities": json.loads(row["capabilities"]) if row["capabilities"] else None,
                "is_stale": is_stale,
            })
        return workers

def get_job_metrics() -> Dict[str, Any]:
    """Get job metrics for the /metrics/summary endpoint."""
    with get_db() as conn:
        # Counts by status
        status_counts = {}
        for row in conn.execute("SELECT status, COUNT(*) as count FROM jobs GROUP BY status"):
            status_counts[row["status"]] = row["count"]
        
        # Average duration per job type (for completed jobs)
        type_durations = {}
        for row in conn.execute("""
            SELECT type, 
                   AVG((julianday(completed_at) - julianday(created_at)) * 86400) as avg_duration
            FROM jobs
            WHERE status = 'succeeded' AND completed_at IS NOT NULL
            GROUP BY type
        """):
            type_durations[row["type"]] = round(row["avg_duration"] or 0, 2)
        
        # Retry counts
        retry_stats = {}
        for row in conn.execute("""
            SELECT 
                COUNT(*) as total_jobs,
                SUM(attempts) as total_attempts,
                AVG(attempts) as avg_attempts,
                MAX(attempts) as max_attempts
            FROM jobs
            WHERE status IN ('succeeded', 'dead')
        """):
            retry_stats = {
                "total_jobs": row["total_jobs"] or 0,
                "total_attempts": row["total_attempts"] or 0,
                "avg_attempts": round(row["avg_attempts"] or 0, 2),
                "max_attempts": row["max_attempts"] or 0,
            }
        
        return {
            "status_counts": status_counts,
            "type_durations": type_durations,
            "retry_stats": retry_stats,
        }

