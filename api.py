import asyncio
import logging
import sys
import threading
import time

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

PUBLIC_PORT = 8000
INTERNAL_PORT = 9000


executors_online = {}
next_executor_id = 1
round_robin_index = 0

lock = threading.Lock()

public_app = FastAPI(
    title="Distributed Web Crawler API",
    description="Public API used by clients."
)

internal_app = FastAPI(
    title="Distributed Web Crawler Internal API",
    description="Internal API used by executors.",
    docs_url=None,
    redoc_url=None,
    openapi_url=None
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] API: %(message)s",
    stream=sys.stdout,  # Explicitly send to stdout instead of default stderr
)


class ExecutorRegistration(BaseModel):
    url: str


class CrawlRequest(BaseModel):
    url: str


# -------------------------
# Internal executor endpoints
# -------------------------

@internal_app.post("/register")
def register_executor(request: ExecutorRegistration):
    global next_executor_id
    with lock:
        if request.url in executors_online.values():
            for existing_id, url in executors_online.items():
                if request.url == url:
                    executor_id = existing_id
        else:
            executor_id = next_executor_id
            next_executor_id += 1

        executors_online[executor_id] = {
            "url": request.url,
            "online_since": time.time()
        }

    print(f"[Internal API] Registered executor {executor_id}: {request.url}")

    return {
        "id": executor_id,
        "status": "registered",
        "message": f"Executor registered as P{executor_id}."
    }


# -------------------------
# Public client endpoints
# -------------------------

@public_app.post("/crawl")
def crawl(request: CrawlRequest):
    while True:
        executor_url = choose_executor_round_robin()

        try:
            response = httpx.post(
                f"{executor_url}/task",
                json={
                    "task_type": "crawl",
                    "params": {"url": request.url},
                },
                timeout=5
            )
            response.raise_for_status()
            response_data = response.json()

            return {
                "status": "accepted",
                "worker": response_data["worker"],
                "message": f"URL sent to executors: {request.url}"
            }

        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Selected executor is unavailable. Reason: {exc}"
            )


@public_app.get("/status")
def status():
    executor_url = choose_executor_round_robin()

    try:
        response = httpx.get(
            f"{executor_url}/status",
            timeout=5
        )

        return response.json()

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Selected executor is unavailable."
        )


@public_app.get("/health")
def health():
    return {
        "status": "ok",
    }


@internal_app.get("/executors")
def get_executors():
    with lock:
        return [
            {
                "id": executor_id,
                "url": info["url"]
            }
            for executor_id, info in executors_online.items()
        ]


# -------------------------
# Load balancing
# -------------------------

def choose_executor_round_robin():
    global round_robin_index

    with lock:
        executor_ids = sorted(executors_online.keys())

        if not executor_ids:
            raise HTTPException(
                status_code=503,
                detail="No executors are online."
            )

        executor_id = executor_ids[
            round_robin_index % len(executor_ids)
        ]

        executor_url = executors_online[executor_id]["url"]

        round_robin_index += 1

    return executor_url


async def main():

    config_public = uvicorn.Config(
        "api:public_app",
        host="0.0.0.0",
        port=PUBLIC_PORT,
        reload=False
    )
    config_internal = uvicorn.Config(
        "api:internal_app",
        host="0.0.0.0",
        port=INTERNAL_PORT,
        reload=False
    )

    public_server = uvicorn.Server(config_public)
    internal_server = uvicorn.Server(config_internal)

    await asyncio.gather(public_server.serve(), internal_server.serve())

if __name__ == "__main__":
    asyncio.run(main())
