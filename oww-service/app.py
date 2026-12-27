"""openWakeWord micro-service for the Muse voice listener.

Streams of 16 kHz mono int16 PCM are POSTed per user; per-user model state
is kept server-side so detection works across chunk boundaries.

Memory discipline (this service once leaked several GB):
- ONE wake-word model per user (the configured one), not the whole set
- user states are evicted after IDLE_TTL of silence, capped at MAX_USERS
- openWakeWord accumulates streamed audio internally (raw_data) and grows
  without bound during continuous listening; model.reset() every
  RESET_EVERY frames keeps those buffers bounded
- systemd MemoryMax on the unit restarts us if we ever misbehave anyway
"""
import base64
import gc
import logging
import os
import time

import numpy as np
from fastapi import FastAPI, HTTPException
from openwakeword.model import Model
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("oww")

# The wake-word model this instance serves. openwakeword MUTATES the
# wakeword_models list in place (names -> .onnx paths), so pass a copy.
OWW_MODEL = os.environ.get("OWW_MODEL", "alexa")
FRAME_SAMPLES = 1280  # 80 ms at 16 kHz
MAX_USERS = 8
IDLE_TTL_SECONDS = 60
RESET_EVERY_FRAMES = 250  # ~20 s of streamed audio

app = FastAPI()
user_state: dict[str, dict] = {}


def evict_idle_states() -> None:
    now = time.time()
    for key in list(user_state.keys()):
        if now - user_state[key]["last_seen"] > IDLE_TTL_SECONDS:
            user_state.pop(key, None)
            gc.collect()

    while len(user_state) > MAX_USERS:
        oldest = min(user_state, key=lambda k: user_state[k]["last_seen"])
        user_state.pop(oldest, None)
        gc.collect()


def get_state(user_id: str) -> dict:
    state = user_state.get(user_id)
    if state is None:
        model = Model(wakeword_models=[OWW_MODEL], inference_framework="onnx")
        state = {"model": model, "frames": 0, "last_seen": time.time()}
        user_state[user_id] = state

    return state


def rss_kb() -> int:
    with open("/proc/self/status", encoding="utf-8") as status:
        for line in status:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])

    return 0


class DetectRequest(BaseModel):
    userId: str
    # 16 kHz mono int16 little-endian PCM, length multiple of 1280 samples
    pcm_b64: str


def decode_pcm(b64: str) -> np.ndarray:
    pcm = np.frombuffer(base64.b64decode(b64), dtype=np.int16)
    if pcm.size % FRAME_SAMPLES != 0:
        raise HTTPException(status_code=400, detail="pcm must be multiples of 1280 samples")
    return pcm


@app.get("/models")
def models() -> dict:
    return {"models": [OWW_MODEL]}


@app.get("/health")
def health() -> dict:
    return {"users": len(user_state), "models": [OWW_MODEL], "rss_kb": rss_kb()}


@app.post("/reset")
def reset(userId: str) -> dict:
    user_state.pop(userId, None)
    gc.collect()
    return {"ok": True}


@app.post("/detect")
def detect(req: DetectRequest) -> dict:
    evict_idle_states()
    pcm = decode_pcm(req.pcm_b64)

    state = get_state(req.userId)
    model = state["model"]
    frames = pcm.reshape(-1, FRAME_SAMPLES)
    peak = 0.0

    for frame in frames:
        scores = model.predict(frame)
        peak = max(peak, float(max(scores.values())))
        state["frames"] += 1
        if state["frames"] % RESET_EVERY_FRAMES == 0:
            model.reset()

    state["last_seen"] = time.time()
    return {"scores": {OWW_MODEL: peak}, "frames": int(frames.shape[0])}
