import argparse
import random
import time
import httpx

def run_sleep(payload):
    seconds = int(payload.get("seconds", 1))
    time.sleep(max(0, seconds))
    return {"slept": seconds}

def run_flaky(payload):
    p = float(payload.get("fail_prob", 0.3))
    if random.random() < p:
        raise RuntimeError(f"flaky failure (p={p})")
    return {"ok": True, "fail_prob": p}

HANDLERS = {
    "sleep": run_sleep,
    "flaky": run_flaky,
}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--server", default="http://127.0.0.1:8000")
    args = ap.parse_args()

    worker_id = args.id
    server = args.server

    with httpx.Client(timeout=10.0) as client:
        while True:
            r = client.post(f"{server}/worker/poll", json={"worker_id": worker_id})
            r.raise_for_status()
            data = r.json()
            job = data.get("job")
            if not job:
                time.sleep(random.uniform(2, 5))
                continue

            job_id = job["job_id"]
            job_type = job["type"]
            payload = job.get("payload", {})
            lease_token = job["lease_token"]

            try:
                handler = HANDLERS[job_type]
                result = handler(payload)
                client.post(
                    f"{server}/jobs/{job_id}/complete",
                    json={"worker_id": worker_id, "lease_token": lease_token, "result": result},
                ).raise_for_status()
                print(f"[{worker_id}] succeeded {job_id} ({job_type})")
            except Exception as e:
                client.post(
                    f"{server}/jobs/{job_id}/fail",
                    json={
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                        "error": {"type": type(e).__name__, "message": str(e)},
                    },
                ).raise_for_status()
                print(f"[{worker_id}] failed {job_id} ({job_type}): {e}")

if __name__ == "__main__":
    main()

