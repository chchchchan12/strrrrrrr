
import os
import json
import asyncio
from datetime import datetime, timezone

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI(title="SAFE-SIGHT Cloud Server")

# Render 환경변수에 설정할 접속 토큰
ACCESS_TOKEN = os.environ.get("SAFESIGHT_TOKEN", "")

latest = {
    "connected": False,
    "timestamp": "",
    "riskScore": 0,
    "riskLevel": "안전",
    "detectionCount": 0,
    "confidence": 0,
    "components": {"size": 0, "position": 0, "persistence": 0},
    "warning": False,
    "highRisk": False,
    "frameBase64": None,
    "frameMime": "image/jpeg",
}

rooms = set()
worker_connected = False
lock = asyncio.Lock()


def authorized(ws: WebSocket) -> bool:
    if not ACCESS_TOKEN:
        return True
    return ws.query_params.get("token") == ACCESS_TOKEN


async def broadcast(data: dict):
    dead = []
    for ws in list(rooms):
        try:
            await ws.send_json(data)
        except Exception:
            dead.append(ws)

    for ws in dead:
        rooms.discard(ws)


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return """
<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SAFE-SIGHT 상황실</title>
<style>
body { background:#111827; color:white; font-family:Arial,sans-serif;
       margin:0; padding:24px; }
h1 { margin-top:0; }
.grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr));
        gap:14px; margin:20px 0; }
.card { background:#1f2937; padding:18px; border-radius:12px; }
.value { font-size:28px; font-weight:bold; margin-top:8px; }
#video { width:100%; max-height:65vh; object-fit:contain;
         background:#000; border-radius:12px; }
#status { color:#fbbf24; }
#warning { color:#f87171; font-size:24px; font-weight:bold; }
</style>
</head>
<body>
<h1>SAFE-SIGHT 건설현장 낙상위험 상황실</h1>
<p>서버 연결 상태: <span id="status">연결 확인 중</span></p>
<p id="warning"></p>

<div class="grid">
  <div class="card">위험 점수<div class="value" id="score">0</div></div>
  <div class="card">위험 단계<div class="value" id="level">안전</div></div>
  <div class="card">개구부 탐지 수<div class="value" id="count">0</div></div>
  <div class="card">탐지 신뢰도<div class="value" id="confidence">0%</div></div>
</div>

<div class="card">
  <h3>작업자 전송 영상</h3>
  <img id="video" alt="작업자 영상 대기 중">
</div>

<div class="grid">
  <div class="card">개구부 크기 점수<div class="value" id="size">0</div></div>
  <div class="card">화면 위치 점수<div class="value" id="position">0</div></div>
  <div class="card">지속 시간 점수<div class="value" id="persistence">0</div></div>
  <div class="card">마지막 수신<div class="value" id="time">-</div></div>
</div>

<script>
const params = new URLSearchParams(location.search);
const token = params.get("token") || "";
const protocol = location.protocol === "https:" ? "wss:" : "ws:";
const socket = new WebSocket(
  `${protocol}//${location.host}/ws/room?token=${encodeURIComponent(token)}`
);

socket.onopen = () => {
  document.getElementById("status").textContent = "상황실 연결됨";
  socket.send("ready");
};

socket.onclose = () => {
  document.getElementById("status").textContent = "연결 끊김";
};

socket.onmessage = (event) => {
  const data = JSON.parse(event.data);

  if (data.type === "status") {
    document.getElementById("status").textContent =
      data.connected ? "작업자 연결됨" : "작업자 연결 대기";
    return;
  }

  document.getElementById("status").textContent =
    data.connected ? "작업자 연결됨" : "작업자 연결 대기";

  document.getElementById("score").textContent = data.riskScore ?? 0;
  document.getElementById("level").textContent = data.riskLevel ?? "안전";
  document.getElementById("count").textContent = data.detectionCount ?? 0;
  document.getElementById("confidence").textContent =
    Math.round((data.confidence ?? 0) * 100) + "%";

  const c = data.components || {};
  document.getElementById("size").textContent = c.size ?? 0;
  document.getElementById("position").textContent = c.position ?? 0;
  document.getElementById("persistence").textContent = c.persistence ?? 0;
  document.getElementById("time").textContent =
    data.timestamp || new Date().toLocaleTimeString();

  document.getElementById("warning").textContent =
    data.highRisk || data.warning ? "⚠ 위험 상황 감지!" : "";

  if (data.frameBase64) {
    const mime = data.frameMime || "image/jpeg";
    document.getElementById("video").src =
      `data:${mime};base64,${data.frameBase64}`;
  }
};
</script>
</body>
</html>
"""


@app.get("/health")
async def health():
    return {
        "ok": True,
        "workerConnected": worker_connected,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.websocket("/ws/worker")
async def worker_socket(ws: WebSocket):
    global worker_connected

    if not authorized(ws):
        await ws.close(code=1008)
        return

    await ws.accept()
    worker_connected = True

    await broadcast({"type": "status", "connected": True})

    try:
        while True:
            raw = await ws.receive_text()
            data = json.loads(raw)

            async with lock:
                latest.update(data)
                latest["connected"] = True

            await broadcast(latest.copy())

    except WebSocketDisconnect:
        worker_connected = False
        async with lock:
            latest["connected"] = False
        await broadcast({"type": "status", "connected": False})


@app.websocket("/ws/room")
async def room_socket(ws: WebSocket):
    if not authorized(ws):
        await ws.close(code=1008)
        return

    await ws.accept()
    rooms.add(ws)

    # 새로 접속한 상황실에도 가장 최근 데이터를 전송
    async with lock:
        current = latest.copy()

    await ws.send_json({
        "type": "status",
        "connected": worker_connected
    })
    await ws.send_json(current)

    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        rooms.discard(ws)


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
