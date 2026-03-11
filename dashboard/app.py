from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from typing import Dict, List, Any
from collections import deque
import time
import requests
import os
from app.api.client import send_chat_message, send_crash_command
# from app.config import load_cluster_config

# config = load_cluster_config("configs/cluster.docker.json")

app = FastAPI()
templates = Jinja2Templates(directory="dashboard/templates")

# In-memory dashboard state
cluster_state: Dict[str, Any] = {
    "leader_id": None,
    "nodes": {},         # node_id -> {alive, role, last_heartbeat, log_len, view_id}
    "messages": [],      # committed messages
    "events": deque(maxlen=100)
}

NODE_HTTP_MAP = {
    "1": os.getenv("NODE1_URL", "http://node1:9001"),
    "2": os.getenv("NODE2_URL", "http://node2:9002"),
    "3": os.getenv("NODE3_URL", "http://node3:9003"),
}

class EventPayload(BaseModel):
    node_id: str
    event: str
    data: Dict[str, Any] = {}

class NodeStatePayload(BaseModel):
    node_id: str
    alive: bool = True
    role: str = "unknown"
    leader_id: str | None = None
    last_heartbeat: float | None = None
    log_len: int = 0
    view_id: int | None = None

class SendMessagePayload(BaseModel):
    conversation_id: str
    sender: str
    text: str
    target_node: str = "1"

class KillNodePayload(BaseModel):
    target_node: str

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})

@app.get("/state")
async def get_state():
    state = dict(cluster_state)
    state["events"] = list(cluster_state["events"])

    now = time.time()
    derived_nodes = {}

    for node_id, node in cluster_state["nodes"].items():
        node_copy = dict(node)
        reported_at = node_copy.get("reported_at", 0)
        if now - reported_at > 3.0:
            node_copy["alive"] = False
        derived_nodes[node_id] = node_copy

    state["nodes"] = derived_nodes
    return JSONResponse(state)
@app.post("/events")
async def post_event(payload: EventPayload):
    entry = {
        "ts": time.strftime("%H:%M:%S"),
        "node_id": payload.node_id,
        "event": payload.event,
        "data": payload.data,
    }
    cluster_state["events"].appendleft(entry)

    if payload.event == "leader_changed":
        cluster_state["leader_id"] = str(payload.data.get("leader_id"))

    if payload.event == "message_committed":
        msg = payload.data.get("message")
        if msg:
            cluster_state["messages"].append(msg)

    return {"ok": True}

@app.post("/node-state")
async def post_node_state(payload: NodeStatePayload):
    node_state = payload.model_dump()
    node_state["reported_at"] = time.time()
    cluster_state["nodes"][payload.node_id] = node_state

    if payload.leader_id is not None:
        cluster_state["leader_id"] = str(payload.leader_id)

    return {"ok": True}




from app.settings import load_config

cluster_config = load_config("configs/cluster.docker.json")

@app.post("/send-message")
async def send_message(payload: SendMessagePayload):
    ok = await send_chat_message(
        cluster_config,
        int(payload.target_node),
        payload.conversation_id,
        payload.sender,
        payload.text,
    )
    return {"ok": ok}

@app.post("/kill-node")
async def kill_node(payload: KillNodePayload):
    result = await send_crash_command(
        cluster_config,
        int(payload.target_node),
    )
    return {"ok": True, "result": result}