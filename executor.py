import json
import logging
import os
import re
import socket
import sys
import threading
import time
import urllib.parse
from html.parser import HTMLParser
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

API_URL = os.getenv("API_URL", "http://crawler-api:9000")
SERVICE_NAME = os.getenv("SERVICE_NAME", "crawler-executor")
LINKS_DIR = Path(os.getenv("LINKS_DIR", "/app/data/links"))
MAX_PID = os.getenv("MAX_PID", 10)

LINKS_DIR.mkdir(parents=True, exist_ok=True)
current_id = 0
round_robin_index = 1

logger = logging.getLogger(__name__)


app = FastAPI(
    title="Distributed Web Crawler Executor",
    description="Executor that crawls pages and participates in ring election."
)

leader_id = None
neighbor_id = None

ip_address = socket.gethostbyname(socket.gethostname())
current_url = f"http://{ip_address}:9000"


queue = []
visited = set()
links_found = 0

leader_lock = threading.Lock()
neighbor_lock = threading.Lock()
api_lock = threading.Lock()
crawl_lock = threading.Lock()
election_lock = threading.Lock()

known_nodes = {}


class TaskRequest(BaseModel):
    task_type: str
    params: dict[str, str]


class ElectionMessage(BaseModel):
    ids: list[int]
    initiator: int


class CoordinatorMessage(BaseModel):
    leader: int
    origin: int


class Registration(BaseModel):
    id: int
    url: str


class Heartbeat(BaseModel):
    id: int
    url: str
    known_nodes: list[Registration]


class ExtractorLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            for name, value in attrs:
                if name == "href" and value:
                    self.links.append(value)


@app.post("/heartbeat")
def heartbeat(message: Heartbeat):
    return {"status": "ok"}

def choose_worker_round_robin():
    global round_robin_index
    executor_ids = sorted(known_nodes.keys())
    executor_id = executor_ids[
        round_robin_index % len(executor_ids)
    ]
    round_robin_index += 1
    return executor_id

@app.post("/subtask")
def receive_delegated_task(request: TaskRequest):
    url = request.params["url"]
    logger.info(f"Received subtask from leader: {url}")
    threading.Thread(
        target=crawl_in_background,
        args=(url,),
        daemon=True
    ).start()
    return {"accepted": True}

@app.post("/task")
def receive_task(request: TaskRequest):
    logger.info(f"Received task: Type {request.task_type} Params: {request.params}")

    if current_id == leader_id:
        while(True):
            worker_id = choose_worker_round_robin()
            worker_url = known_nodes[worker_id]
            logger.info(f"Leader... Forwarding subtask to worker: P[{worker_id}]")
            try:
                response = httpx.post(
                    f"{worker_url}/subtask",
                    json={"task_type": request.task_type, "params": request.params}
                )
                response.raise_for_status()
                return {
                    "status": "accepted",
                    "worker": worker_id,
                    "message": "URL queued for background crawling..."
                }
            except Exception as exc:
                logger.error(f"Cannot send message to worker P[{worker_id}]. Reason: {exc}")

    else:
        logger.info(f"Not a leader... Forwarding task to leader: P[{leader_id}]")
        leader_url = known_nodes[leader_id]
        try:
            response = httpx.post(
                f"{leader_url}/task",
                json={"task_type": request.task_type, "params": request.params}
            )
            response.raise_for_status()
            response_data = response.json()
            return {
                "status": "accepted",
                "worker": response_data["worker"],
                "message": "URL queued for background crawling..."
            }
        except Exception as exc:
            logger.error(f"Cannot send message to leader. Reason: {exc}")
            threading.Thread(target=start_election).start()
            raise HTTPException(
                status_code=503,
                detail=f"Selected executor is unavailable. Reason: {exc}"
            )



@app.get("/status")
def status():
    global current_id, known_nodes
    while not current_id:
        time.sleep(1)
    return {
        "current_ip": ip_address,
        "current_id": current_id,
        "next_id": neighbor_id,
        "leader_id": leader_id,
        "pages_crawled": len(visited),
        "links_found": links_found,
        "urls_in_queue": len(queue),
        "known_nodes": list(known_nodes.keys())
    }


@app.post("/election")
def election(message: ElectionMessage):
    global leader_id
    ids = message.ids

    if current_id not in ids:
        ids.append(current_id)

    if message.initiator not in known_nodes:
        pass

    if message.initiator == current_id:
        new_leader = max(ids)
        leader_id = new_leader


        logger.info(
            f"Election finished. New leader: P{new_leader}"
        )

        with leader_lock:
            leader_id = new_leader

        announce_coordinator(new_leader, current_id)

    else:
        send_election_message(ids, message.initiator)

    return {"status": "ok"}


@app.post("/coordinator")
def coordinator(message: CoordinatorMessage):
    global leader_id

    if message.leader < current_id:
        logger.info(f"Rejected leader {message.leader}. Current ID {current_id} is bigger. Invoking new Elections!")
        start_election()
        return {"status": "ok"}

    with leader_lock:
        leader_id = message.leader

    logger.info(f"Received accepts coordinator: P{message.leader} announced by P{message.origin}")

    if message.origin != current_id:
        logger.info(f"Forwarding announced coordinator {leader_id} to next process: {neighbor_id}")
        announce_coordinator(message.leader, message.origin)

    return {"status": "ok"}


def find_new_neighbor():
    global neighbor_id, known_nodes
    with neighbor_lock:
        while(True):
            try:
                response = httpx.get(f"{API_URL}/executors")
                response.raise_for_status()
                for node in response.json():
                    known_nodes[node["id"]] = node["url"]
            except Exception as exc:
                logger.error(f"Cannot list api executors: {exc}")

            ids = sorted(known_nodes.keys())

            peer_position = (ids.index(current_id) + 1) % len(ids)
            peer_id = ids[peer_position]

            while(peer_id != current_id):
                logger.info(f"Checking if node P[{peer_id}] is available...")
                if peer_data := probe_peer(peer_id):
                    peer_id = peer_data["id"]
                    if peer_id > current_id or peer_id == ids[0]:
                        logger.info(f"Node {peer_id} with address {known_nodes[peer_id]} is online. Defined as neighbor.")
                        neighbor_id = peer_id
                        return
                peer_position = (peer_position + 1) % len(ids)
                peer_id = ids[peer_position]
                time.sleep(3)

def probe_peer(peer_id) -> bool:
    global known_nodes
    if peer_id == current_id:
        return None
    base_url = known_nodes[peer_id]
    try:
        response = httpx.get(
            f"{base_url}/status",
            timeout=1
        )
        response.raise_for_status()
        data = response.json()
        return {
            "id": data["current_id"],
            "ip": data["current_ip"]
        }
    except Exception as exc:
        logger.warning(f"Peer with ID {peer_id} and address {base_url} not found. Reason: {exc}")

def get_neighbor_url():
    global neighbor_id, known_nodes
    if not neighbor_id:
        find_new_neighbor()
    return known_nodes[neighbor_id]

def send_election_message(ids: list[int], initiator: int):
    neighbor_url = get_neighbor_url()

    try:
        if initiator == current_id:
            logger.info(f"Sending election message from P[{current_id}] to neighbor with message: {ids}")
        else:
            logger.info(f"Forwarding election message from P[{initiator}] to neighbor with message: {ids}")
        response = httpx.post(
            f"{neighbor_url}/election",
            json={
                "ids": ids,
                "initiator": initiator
            },
            timeout=3,
        )
        response.raise_for_status()

        logger.info(
            f"Sent ELECTION message to {neighbor_url}"
        )

    except Exception as error:
        logger.error(
            f"Election message failed: {error}"
        )
        find_new_neighbor()


def announce_coordinator(new_leader: int, origin: int = None):
    neighbor_url = get_neighbor_url()

    if neighbor_url is None:
        return

    logger.info(f"Announcing coordinator: P[{new_leader}] from P[{origin}]")
    try:
        httpx.post(
            f"{neighbor_url}/coordinator",
            json={
                "leader": new_leader,
                "origin": origin or current_id
            },
            timeout=3
        )

        logger.info(
            f"Sent COORDINATOR message to {neighbor_url}"
        )

    except Exception as error:
        logger.error(
            f"Coordinator message failed: {error}"
        )
        find_new_neighbor()


def start_election():
    logger.warning(
        "Leader failed. Starting ring election."
    )
    with election_lock:
        send_election_message(
            [current_id],
            current_id
        )


def url_to_filename(url: str) -> str:
    filename = re.sub(r"[^a-zA-Z0-9]", "_", url)

    if len(filename) > 120:
        filename = filename[:120]

    return f"{filename}_{int(time.time())}.json"


def save_links(url: str, links: list[str]):
    filename = url_to_filename(url)
    filepath = LINKS_DIR / filename

    data = {
        "url": url,
        "links": links,
        "total_links": len(links),
        "saved_at": time.time()
    }

    with open(filepath, "w", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            ensure_ascii=False,
            indent=2
        )

    logger.info(
        f"Saved {len(links)} links for {url} in {filepath}"
    )


def crawl_url(url: str) -> list[str]:
    global links_found

    try:
        response = httpx.get(
            url,
            timeout=5,
            follow_redirects=True
        )

        content = response.text

        extractor = ExtractorLinks()
        extractor.feed(content)

        links = []

        for link in extractor.links[:10]:
            full_link = urllib.parse.urljoin(url, link)

            if full_link.startswith("http"):
                links.append(full_link)

        with crawl_lock:
            visited.add(url)
            links_found += len(links)

        save_links(url, links)

        return links

    except Exception as error:
        logger.info(
            f"Failed to crawl {url}: {error}"
        )

        return []


def crawl_in_background(url: str):
    links = crawl_url(url)

    logger.info(
        f"Finished crawling {url}. Found {len(links)} links."
    )


def register_with_api():
    global current_id, known_nodes

    try:
        register_url = f"{API_URL}/register"
        logger.info(f"Registering with API using URL {register_url}")
        response = httpx.post(
            register_url,
            json={
                "url": current_url
            },
            timeout=5
        )

        response_data = response.json()
        current_id = response_data["id"]
        with neighbor_lock:
            known_nodes[current_id] = current_url
        logger.info(f"Assigned ID: {current_id}")

    except Exception as error:
        logger.error(f"Could not register with API: {error}")


def send_peer_heartbeat():
    with api_lock:
        while current_id is None:
            time.sleep(1)


    while True:
        neighbor_url = get_neighbor_url()
        logger.debug(f"Sending heartbeat to neighbor {neighbor_id} with url {neighbor_url}")
        try:
            response = httpx.post(
                f"{neighbor_url}/heartbeat",
                json={
                    "id": current_id,
                    "url": current_url,
                    "known_nodes": [{"id": pid, "url": url} for pid, url in known_nodes.items()]
                },
                timeout=3
            )
            response.raise_for_status()

        except Exception as error:
            logger.error(
                f"Heartbeat failed: {error}"
            )
            find_new_neighbor()
        time.sleep(5)


def monitor_leader():
    global leader_id, current_id, known_nodes
    while current_id is None or neighbor_id is None:
        time.sleep(1)

    while True:
        with leader_lock:
            current_leader = leader_id

        if not current_leader:
            start_election()

        if current_leader == current_id:
            continue

        leader_url = known_nodes.get(current_leader)

        if leader_url is None:
            continue

        try:
            response = httpx.get(
                f"{leader_url}/status",
                timeout=2
            )
            response.raise_for_status()

        except Exception:
            logger.error(
                f"Leader P{current_leader} is unavailable."
            )
            start_election()
        time.sleep(5)



@app.on_event("startup")
def startup():
    global known_nodes
    while not current_id:
        register_with_api()

    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [%(levelname)s] Executor {current_id}: %(message)s",
        stream=sys.stdout,  # Explicitly send to stdout instead of default stderr
        force=True
    )
    time.sleep(2)

    logger.info(f"Known nodes: {known_nodes}")

    threading.Thread(
        target=send_peer_heartbeat,
        daemon=True
    ).start()

    threading.Thread(
        target=monitor_leader,
        daemon=True
    ).start()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "executor:app",
        host="0.0.0.0",
        port=9000,
        reload=False
    )

