import asyncio
import logging
import os
import secrets
from contextlib import asynccontextmanager
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("physics-review-bridge")

E2B_PUBLIC_BASE = (os.environ.get("E2B_PUBLIC_BASE") or "").rstrip("/")
E2B_SANDBOX_ID = (os.environ.get("E2B_SANDBOX_ID") or "").strip()
E2B_API_KEY = (os.environ.get("E2B_API_KEY") or "").strip()
BRIDGE_TOKEN = (os.environ.get("BRIDGE_TOKEN") or "").strip()

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length",
}


def require_auth(request: Request) -> None:
    if not BRIDGE_TOKEN:
        return
    auth = request.headers.get("authorization", "")
    token = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    if not token:
        token = request.query_params.get("token", "")
    if not secrets.compare_digest(token, BRIDGE_TOKEN):
        raise HTTPException(status_code=401, detail="unauthorized")


def upstream_base() -> str:
    if E2B_PUBLIC_BASE:
        return E2B_PUBLIC_BASE
    if E2B_SANDBOX_ID:
        return f"https://8000-{E2B_SANDBOX_ID}.e2b.app"
    return ""


def internal_headers() -> dict:
    return {"x-bridge-token": BRIDGE_TOKEN} if BRIDGE_TOKEN else {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=15.0, read=None, write=30.0, pool=None),
        follow_redirects=False,
    )
    log.info("bridge starting; e2b=%s sandbox=%s", upstream_base(), E2B_SANDBOX_ID)
    try:
        yield
    finally:
        await app.state.client.aclose()


app = FastAPI(title="physics-review-bridge", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    base = upstream_base()
    out = {
        "ok": bool(base),
        "bridge": "physics-review-bridge",
        "e2b_base": base,
        "sandbox_id": E2B_SANDBOX_ID,
        "auth_required": bool(BRIDGE_TOKEN),
    }
    if base:
        try:
            r = await app.state.client.get(base + "/health", timeout=15.0)
            out["e2b_status"] = r.status_code
            out["e2b_body"] = r.text[:300]
            out["ok"] = r.status_code == 200 and bool(base)
        except Exception as exc:
            out["ok"] = False
            out["error"] = f"{type(exc).__name__}: {exc}"
    return JSONResponse(out)


@app.get("/api/health")
async def api_health():
    return await health()


@app.post("/api/review")
async def api_review(request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    try:
        payload = await request.json()
    except Exception:
        return JSONResponse({"status": "failed", "error": "invalid json"}, status_code=400)
    question = str(payload.get("question") or "").strip()
    draft = str(payload.get("draft") or "").strip()
    if not question or not draft:
        return JSONResponse(
            {"status": "failed", "error": "question and draft are required"},
            status_code=400,
        )
    try:
        r = await app.state.client.post(
            base + "/review",
            json={"question": question, "draft": draft},
            headers=internal_headers(),
            timeout=210.0,
        )
    except Exception as exc:
        log.warning("review upstream failed: %s", exc)
        return JSONResponse(
            {"status": "failed", "error": f"E2B unreachable: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    if r.status_code != 200:
        return JSONResponse(
            {
                "status": "failed",
                "error": "E2B review failed",
                "upstream_status": r.status_code,
                "upstream_body": r.text[:300],
            },
            status_code=502,
        )
    return JSONResponse(r.json())


@app.post("/api/publish")
async def api_publish(request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    try:
        payload = await request.json()
    except Exception:
        return JSONResponse(
            {"published": False, "status": "invalid_json"},
            status_code=400,
        )
    review_id = str(payload.get("review_id") or "").strip()
    final_answer = str(payload.get("final_answer") or "").strip()
    if not review_id or not final_answer:
        return JSONResponse(
            {"published": False, "status": "invalid_input", "error": "review_id and final_answer are required"},
            status_code=400,
        )
    try:
        r = await app.state.client.post(
            base + "/publish",
            json={"review_id": review_id, "final_answer": final_answer},
            headers=internal_headers(),
            timeout=60.0,
        )
    except Exception as exc:
        log.warning("publish upstream failed: %s", exc)
        return JSONResponse(
            {"published": False, "status": "error", "error": f"E2B unreachable: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    if r.status_code != 200:
        return JSONResponse(
            {
                "published": False,
                "status": "error",
                "upstream_status": r.status_code,
                "upstream_body": r.text[:300],
            },
            status_code=502,
        )
    return JSONResponse(r.json())


@app.get("/api/status/{review_id}")
async def api_status(review_id: str, request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    try:
        r = await app.state.client.get(
            base + f"/review/{review_id}",
            headers=internal_headers(),
            timeout=15.0,
        )
    except Exception as exc:
        return JSONResponse(
            {"found": False, "error": f"E2B unreachable: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    if r.status_code == 404:
        return JSONResponse({"found": False, "review_id": review_id}, status_code=404)
    if r.status_code != 200:
        return JSONResponse(
            {"found": False, "error": "E2B status failed", "upstream_status": r.status_code},
            status_code=502,
        )
    return JSONResponse(r.json())


@app.api_route("/mcp", methods=["GET", "POST", "DELETE", "OPTIONS"])
@app.api_route("/mcp/", methods=["GET", "POST", "DELETE", "OPTIONS"])
async def mcp(request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    body = await request.body()
    headers = {
        k: v for k, v in request.headers.items()
        if k.lower() not in HOP_BY_HOP and k.lower() != "content-type"
    }
    headers["host"] = urlparse(base).netloc
    headers["content-type"] = request.headers.get("content-type", "application/json")
    try:
        upstream = app.state.client.build_request(
            request.method, base + "/mcp", headers=headers, content=body
        )
        resp = await app.state.client.send(upstream, stream=True)
    except Exception as exc:
        log.warning("upstream connect failed: %s", exc)
        return JSONResponse(
            {"error": f"E2B unreachable: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    resp_headers = {
        k: v for k, v in resp.headers.items()
        if k.lower() not in HOP_BY_HOP
        and k.lower() not in ("content-encoding", "content-type")
    }

    async def stream():
        try:
            async for chunk in resp.aiter_bytes():
                yield chunk
        finally:
            await resp.aclose()

    log.info("%s /mcp -> %s", request.method, resp.status_code)
    return StreamingResponse(
        stream(),
        status_code=resp.status_code,
        headers=resp_headers,
        media_type=resp.headers.get("content-type", "application/json"),
    )


@app.post("/admin/ensure")
async def admin_ensure(request: Request):
    require_auth(request)
    if not E2B_SANDBOX_ID:
        raise HTTPException(status_code=400, detail="E2B_SANDBOX_ID is not set")
    if not E2B_API_KEY:
        raise HTTPException(status_code=400, detail="E2B_API_KEY is not set")
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=400, detail="E2B_PUBLIC_BASE is not set")
    try:
        r = await app.state.client.get(base + "/health", timeout=15.0)
        if r.status_code == 200:
            return {"ok": True, "action": "already_healthy", "health": r.text[:300]}
    except Exception:
        pass
    from e2b import Sandbox

    def start_server():
        sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
        handle = sbx.commands.run(
            "/home/user/venv/bin/python server.py",
            background=True,
            cwd="/home/user/physics-review",
            envs={"PUBLIC_BASE_URL": base, "BRIDGE_TOKEN": BRIDGE_TOKEN},
            timeout=3600,
        )
        return getattr(handle, "pid", None)

    try:
        pid = await asyncio.to_thread(start_server)
    except Exception as exc:
        return JSONResponse(
            {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
            status_code=502,
        )
    for _ in range(30):
        await asyncio.sleep(2)
        try:
            r = await app.state.client.get(base + "/health", timeout=10.0)
            if r.status_code == 200:
                return {"ok": True, "action": "started", "pid": pid, "health": r.text[:300]}
        except Exception:
            pass
    return JSONResponse(
        {"ok": False, "action": "started_but_not_healthy", "pid": pid},
        status_code=504,
    )


@app.get("/admin/status")
async def admin_status(request: Request):
    require_auth(request)
    if not E2B_SANDBOX_ID or not E2B_API_KEY:
        raise HTTPException(status_code=400, detail="E2B sandbox is not configured")
    from e2b import Sandbox

    def inspect():
        sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
        r = sbx.commands.run(
            "ps aux | grep -E 'server.py|uvicorn' | grep -v grep; echo '---'; "
            "ls -l /home/user/physics-review | head -20",
            timeout=15,
        )
        return r.stdout

    try:
        text = await asyncio.to_thread(inspect)
        return {"ok": True, "sandbox_id": E2B_SANDBOX_ID, "output": text}
    except Exception as exc:
        return JSONResponse(
            {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
            status_code=502,
        )
