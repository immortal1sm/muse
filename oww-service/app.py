"""openWakeWord micro-service for the Muse voice listener.

Streams of 16 kHz mono int16 PCM are POSTed per user; per-user model state
is kept server-side so detection works across chunk boundaries.
"""
import io
import logging

import numpy as np
from fastapi import FastAPI, HTTPException
from openwakeword.model import Model
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("oww")

MODELS_TUPLESAFE = ["alexa", "hey_jarvis", "hey_mycroft", "hey_rhasspy"]
FRAME_SAMPLES = 1280  # 80 ms at 16 kHz

app = FastAPI()
user_state: dict[str, dict] = {}
shared_model = Model(wakeword_models=list(MODELS_TUPLESAFE), inference_framework="onnx")
MODEL_NAMES = list(shared_model.models.keys())
logger.info("loaded models: %s", MODEL_NAMES)


class DetectRequest(BaseModel):
    userId: str
    # 16 kHz mono int16 little-endian PCM, length multiple of 1280 samples
    pcm_b64: str


def decode_pcm(b64: str) -> np.ndarray:
    raw = io.BytesIO(__import__("base64").b64decode(b64))
    pcm = np.frombuffer(raw.getvalue(), dtype=np.int16)
    if pcm.size % FRAME_SAMPLES != 0:
        raise HTTPException(status_code=400, detail="pcm must be multiples of 1280 samples")
    return pcm


@app.get("/models")
def models() -> dict:
    return {"models": MODEL_NAMES}


@app.post("/reset")
def reset(userId: str) -> dict:
    user_state.pop(userId, None)
    return {"ok": True}


@app.post("/detect")
def detect(req: DetectRequest) -> dict:
    state = user_state.setdefault(userId := req.userId, {"model": Model(wakeword_models=list(MODELS_TUPLESAFE), inference_framework="onnx"), "scores": {}})
    pcm = decode_pcm(req.pcm_b64)
    frames = pcm.reshape(-1, FRAME_SAMPLES)

    peak_scores = {name: 0.0 for name in MODELS_TUPLESAFE}

    def base_name(name: str) -> str:
        # 'alexa_v0.1', 'hey_jarvis_v2_general', ... -> 'alexa', 'hey_jarvis'
        for base in MODELS_TUPLESAFE:
            if name == base or name.startswith(base + "_"):
                return base

        return name

    for frame in frames:
        scores = state["model"].predict(frame)
        for name, value in scores.items():
            short = base_name(name)
            peak_scores[short] = max(peak_scores.get(short, 0.0), float(value))
            state["scores"][short] = float(value)

    return {"scores": peak_scores, "frames": int(frames.shape[0])}


@app.get("/health")
def health() -> dict:
    return {"users": len(user_state), "models": MODEL_NAMES}


@app.get('/version')
def version() -> dict:
    return {'app': 'v2-normalized'}
