import asyncio
import json
import logging
import os
import secrets
import time
from contextlib import asynccontextmanager
from urllib.parse import quote, urlparse

import httpx
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("physics-review-bridge")

E2B_PUBLIC_BASE = (os.environ.get("E2B_PUBLIC_BASE") or "").rstrip("/")
E2B_SANDBOX_ID = (os.environ.get("E2B_SANDBOX_ID") or "").strip()
E2B_API_KEY = (os.environ.get("E2B_API_KEY") or "").strip()
BRIDGE_TOKEN = (os.environ.get("BRIDGE_TOKEN") or "").strip()
TICK_TOKEN = (os.environ.get("TICK_TOKEN") or "").strip()
E2B_SNAPSHOT = (os.environ.get("E2B_SNAPSHOT") or "").strip()
GEMINI_UPSTREAM_PROXY = (os.environ.get("GEMINI_UPSTREAM_PROXY") or "").strip()
RENDER_API_KEY = (os.environ.get("RENDER_API_KEY") or "").strip()
RENDER_SERVICE_ID = (os.environ.get("RENDER_SERVICE_ID") or "").strip()
BARK_KEY = (os.environ.get("BARK_KEY") or "").strip()
PUSHPLUS_TOKEN = (os.environ.get("PUSHPLUS_TOKEN") or "").strip()
SERVERCHAN_KEY = (os.environ.get("SERVERCHAN_KEY") or "").strip()
ALERT_WEBHOOK = (os.environ.get("ALERT_WEBHOOK") or "").strip()
IDLE_PAUSE_SECONDS = int(os.environ.get("IDLE_PAUSE_SECONDS", "900"))
_alerted_pause_at = ""
_last_activity = time.time()
_sandbox_paused = False
_sandbox_lock = asyncio.Lock()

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


async def call_e2b_mcp(tool_name: str, arguments: dict, timeout: float = 240.0) -> dict:
    """Call the E2B FastMCP server through a real MCP client session."""
    base = upstream_base()
    if not base:
        raise RuntimeError("E2B endpoint is not configured")
    async with streamablehttp_client(
        base + "/mcp",
        headers=internal_headers(),
        timeout=timeout,
    ) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool(tool_name, arguments)
            if result.isError:
                detail = " ".join(
                    getattr(item, "text", "") for item in result.content
                ).strip()
                raise RuntimeError(detail or f"MCP tool {tool_name} failed")
            data = result.structuredContent
            if isinstance(data, dict):
                if set(data) == {"result"} and isinstance(data["result"], dict):
                    return data["result"]
                return data
            for item in result.content:
                text = getattr(item, "text", "")
                try:
                    parsed = json.loads(text)
                except (TypeError, ValueError):
                    continue
                if isinstance(parsed, dict):
                    return parsed
            raise RuntimeError(f"MCP tool {tool_name} returned no structured result")


def mcp_response(data: dict, tool_name: str) -> JSONResponse:
    return JSONResponse({**data, "transport": "mcp", "mcp_tool": tool_name})


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=15.0, read=None, write=30.0, pool=None),
        follow_redirects=False,
    )
    log.info("bridge starting; e2b=%s sandbox=%s", upstream_base(), E2B_SANDBOX_ID)
    if not BRIDGE_TOKEN:
        log.warning("BRIDGE_TOKEN is empty; public endpoints are unauthenticated")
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


async def _post_json(url: str, payload: dict) -> None:
    req = app.state.client.build_request("POST", url, json=payload, timeout=15.0)
    resp = await app.state.client.send(req)
    await resp.aread()


async def _send_alert(title: str, body: str) -> None:
    """Best-effort push through whichever channel is configured."""
    jobs = []
    if BARK_KEY:
        url = f"https://api.day.app/{BARK_KEY}/{quote(title)}/{quote(body)}"
        jobs.append(app.state.client.get(url, timeout=15.0))
    if PUSHPLUS_TOKEN:
        jobs.append(
            _post_json(
                "http://www.pushplus.plus/send",
                {"token": PUSHPLUS_TOKEN, "title": title, "content": body, "template": "txt"},
            )
        )
    if SERVERCHAN_KEY:
        jobs.append(
            _post_json(
                f"https://sctapi.ftqq.com/{SERVERCHAN_KEY}.send",
                {"title": title, "desp": body},
            )
        )
    if ALERT_WEBHOOK:
        jobs.append(_post_json(ALERT_WEBHOOK, {"text": f"{title}\n{body}"}))
    if not jobs:
        return
    results = await asyncio.gather(*jobs, return_exceptions=True)
    for item in results:
        if isinstance(item, Exception):
            log.warning("alert channel failed: %s", item)


def _maybe_alert(reason: str, paused_at: str, code: str = "LOGIN") -> None:
    global _alerted_pause_at
    if not paused_at or paused_at == _alerted_pause_at:
        return
    _alerted_pause_at = paused_at
    if code == "PROXY":
        title = "Gemini 熔断：上游代理不通"
        body = f"代理连续不可用，请检查住宅 SOCKS5。时间：{paused_at} 原因：{reason or 'UPSTREAM_PROXY'}"
    else:
        title = "Gemini 熔断：Cookie 已过期"
        body = f"请重新登录小号。时间：{paused_at} 原因：{reason or 'LOGIN_EXPIRED'}"
    asyncio.create_task(_send_alert(title, body))


@app.get("/health")
async def health():
    global _alerted_pause_at
    base = upstream_base()
    out = {
        "ok": bool(base),
        "bridge": "physics-review-bridge",
        "e2b_base": base,
        "sandbox_id": E2B_SANDBOX_ID,
        "auth_required": bool(BRIDGE_TOKEN),
        "review_transport": "mcp",
    }
    if base:
        try:
            r = await app.state.client.get(base + "/health", timeout=15.0)
            out["e2b_status"] = r.status_code
            out["e2b_body"] = r.text[:300]
            out["ok"] = r.status_code == 200 and bool(base)
            try:
                detail = r.json()
                out["sandbox_paused"] = bool(detail.get("paused"))
                out["pause_code"] = detail.get("pause_code", "")
                if detail.get("pause_reason"):
                    out["pause_reason"] = detail["pause_reason"]
                if detail.get("paused"):
                    _maybe_alert(
                        detail.get("pause_reason", ""),
                        detail.get("paused_at", ""),
                        detail.get("pause_code", "LOGIN"),
                    )
            except Exception:
                pass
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
    _touch()
    await _ensure_awake()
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
        hr = await app.state.client.get(base + "/health", timeout=10.0)
        if hr.status_code == 200 and bool(hr.json().get("paused")):
            detail = hr.json()
            code = detail.get("pause_code") or "LOGIN"
            _maybe_alert(detail.get("pause_reason", ""), detail.get("paused_at", ""), code)
            if code == "PROXY":
                message = "上游代理不可用，复审已熔断；本轮只能输出“未复审”。"
            else:
                message = "Gemini 登录已失效，复审已熔断；本轮只能输出“未复审”。"
            return JSONResponse(
                {
                    "status": "failed",
                    "error": code if code != "LOGIN" else "LOGIN_EXPIRED",
                    "message": message,
                },
                status_code=409,
            )
    except Exception:
        pass
    try:
        data = await call_e2b_mcp(
            "review_physics_draft",
            {"question": question, "draft": draft},
            timeout=240.0,
        )
    except Exception as exc:
        log.warning("review MCP failed: %s", exc)
        return JSONResponse(
            {"status": "failed", "transport": "mcp", "error": f"MCP review failed: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    return mcp_response(data, "review_physics_draft")


@app.post("/api/publish")
async def api_publish(request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    _touch()
    await _ensure_awake()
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
        data = await call_e2b_mcp(
            "publish_physics_final",
            {"review_id": review_id, "final_answer": final_answer},
            timeout=90.0,
        )
    except Exception as exc:
        log.warning("publish MCP failed: %s", exc)
        return JSONResponse(
            {"published": False, "transport": "mcp", "status": "error", "error": f"MCP publish failed: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    return mcp_response(data, "publish_physics_final")


@app.get("/api/status/{review_id}")
async def api_status(review_id: str, request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    _touch()
    await _ensure_awake()
    try:
        data = await call_e2b_mcp(
            "get_physics_review",
            {"review_id": review_id},
            timeout=30.0,
        )
    except Exception as exc:
        return JSONResponse(
            {"found": False, "transport": "mcp", "error": f"MCP status failed: {type(exc).__name__}: {exc}"},
            status_code=502,
        )
    return mcp_response(data, "get_physics_review")


@app.api_route("/mcp", methods=["GET", "POST", "DELETE", "OPTIONS"])
@app.api_route("/mcp/", methods=["GET", "POST", "DELETE", "OPTIONS"])
async def mcp(request: Request):
    require_auth(request)
    base = upstream_base()
    if not base:
        raise HTTPException(status_code=503, detail="E2B endpoint is not configured")
    _touch()
    await _ensure_awake()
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
    async with _sandbox_lock:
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

    async with _sandbox_lock:
        try:
            text = await asyncio.to_thread(inspect)
        except Exception as exc:
            return JSONResponse(
                {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
                status_code=502,
            )
    return {"ok": True, "sandbox_id": E2B_SANDBOX_ID, "output": text}


def _server_env(base: str) -> dict:
    envs = {"PUBLIC_BASE_URL": base, "BRIDGE_TOKEN": BRIDGE_TOKEN}
    if GEMINI_UPSTREAM_PROXY:
        envs.update(
            {
                "GEMINI_PROXY": "http://127.0.0.1:18080",
                "GEMINI_PROFILE_DIR": "/home/user/gemini-profile",
                "HTTP_PROXY": "http://127.0.0.1:18080",
                "HTTPS_PROXY": "http://127.0.0.1:18080",
                "ALL_PROXY": "http://127.0.0.1:18080",
                "NO_PROXY": "localhost,127.0.0.1,::1",
            }
        )
    return envs


def _pause_sandbox() -> bool:
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    return bool(sbx.pause())


def _wake_sandbox() -> bool:
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    sbx.set_timeout(3600)
    return True


def _touch() -> None:
    global _last_activity
    _last_activity = time.time()


async def _ensure_awake() -> None:
    global _sandbox_paused
    if not E2B_SANDBOX_ID:
        return
    async with _sandbox_lock:
        # Double-check after acquiring the lock: another request may have
        # already woken or rebuilt the sandbox while this one was waiting.
        if not _sandbox_paused and await _health_ok():
            return
        try:
            await asyncio.to_thread(_wake_sandbox)
        except Exception as exc:
            log.warning("wake sandbox failed: %s", exc)
            return
        if await _wait_health(limit=20):
            _sandbox_paused = False
            _touch()


def _renew_sandbox() -> bool:
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    sbx.set_timeout(3600)
    return True


def _ensure_server_sync(base: str):
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    handle = sbx.commands.run(
        "/home/user/venv/bin/python server.py",
        background=True,
        cwd="/home/user/physics-review",
        envs=_server_env(base),
        timeout=3600,
    )
    return getattr(handle, "pid", None)


def _kill_sandbox(sid: str) -> None:
    if not sid:
        return
    from e2b import Sandbox

    try:
        # API-level delete; does not connect to or wake the old sandbox.
        Sandbox._cls_kill(sid)
    except Exception as exc:
        log.info("kill old sandbox %s ignored: %s", sid, exc)


def _rebuild_sync():
    from e2b import Sandbox

    old_sid = E2B_SANDBOX_ID
    sbx = Sandbox.create(
        E2B_SNAPSHOT, timeout=3600, network={"allow_public_traffic": True}
    )
    sid = sbx.sandbox_id
    new_base = f"https://8000-{sid}.e2b.app"
    try:
        sbx.commands.run(
            "pkill -f '[l]ocal_proxy.py' || true; pkill -f '[p]ython server.py' || true; sleep 1; true",
            timeout=30,
        )
        if GEMINI_UPSTREAM_PROXY:
            sbx.commands.run(
                "/home/user/venv/bin/python local_proxy.py",
                background=True,
                cwd="/home/user/physics-review",
                envs={"GEMINI_UPSTREAM_PROXY": GEMINI_UPSTREAM_PROXY, "LOCAL_PROXY_PORT": "18080"},
                timeout=3600,
            )
        sbx.commands.run(
            "/home/user/venv/bin/python server.py",
            background=True,
            cwd="/home/user/physics-review",
            envs=_server_env(new_base),
            timeout=3600,
        )
        return sid, new_base, old_sid
    except Exception:
        try:
            sbx.kill()
        except Exception:
            pass
        raise


def _render_env_update(sid: str, base: str) -> None:
    if not (RENDER_API_KEY and RENDER_SERVICE_ID):
        return
    import urllib.request

    headers = {"Authorization": "Bearer " + RENDER_API_KEY, "Content-Type": "application/json"}
    url = f"https://api.render.com/v1/services/{RENDER_SERVICE_ID}/env-vars"
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=30) as resp:
        items = json.loads(resp.read())
    envs = {i["envVar"]["key"]: i["envVar"]["value"] for i in items}
    envs["E2B_SANDBOX_ID"] = sid
    envs["E2B_PUBLIC_BASE"] = base
    body = json.dumps([{"key": k, "value": v} for k, v in envs.items()]).encode()
    req = urllib.request.Request(url, data=body, method="PUT", headers=headers)
    with urllib.request.urlopen(req, timeout=30):
        pass


def _tick_ok(request: Request) -> bool:
    if not TICK_TOKEN:
        return False
    token = request.query_params.get("token", "") or request.headers.get("x-tick-token", "")
    return secrets.compare_digest(token, TICK_TOKEN)


async def _health_ok() -> bool:
    base = upstream_base()
    if not base:
        return False
    try:
        r = await app.state.client.get(base + "/health", timeout=15.0)
        return r.status_code == 200
    except Exception:
        return False


async def _wait_health(limit: int = 30, delay: float = 2.0) -> bool:
    for _ in range(limit):
        if await _health_ok():
            return True
        await asyncio.sleep(delay)
    return False


@app.post("/admin/tick")
async def admin_tick(request: Request, background_tasks: BackgroundTasks):
    """Called by an external scheduler: renew the sandbox or repair the chain."""
    global E2B_SANDBOX_ID, E2B_PUBLIC_BASE, _sandbox_paused
    if not _tick_ok(request):
        raise HTTPException(status_code=401, detail="unauthorized")

    # Serialize wake / restart / rebuild. A request retry and the 10-minute
    # tick must never create two sandboxes at the same time.
    async with _sandbox_lock:
        if _sandbox_paused:
            return {"ok": True, "action": "idle_paused", "sandbox_id": E2B_SANDBOX_ID}
        if await _health_ok():
            idle_seconds = int(time.time() - _last_activity)
            if idle_seconds >= IDLE_PAUSE_SECONDS:
                try:
                    paused = await asyncio.to_thread(_pause_sandbox)
                    _sandbox_paused = bool(paused)
                    return {
                        "ok": True,
                        "action": "paused_idle",
                        "idle_seconds": idle_seconds,
                        "sandbox_id": E2B_SANDBOX_ID,
                    }
                except Exception as exc:
                    log.warning("pause failed: %s", exc)
            try:
                renewed = await asyncio.to_thread(_renew_sandbox)
            except Exception as exc:
                return JSONResponse(
                    {"ok": True, "action": "healthy_but_renew_failed", "error": f"{type(exc).__name__}: {exc}"},
                    status_code=200,
                )
            return {"ok": True, "action": "renewed", "renewed": renewed, "sandbox_id": E2B_SANDBOX_ID}

        base = upstream_base()
        if base and E2B_SANDBOX_ID:
            try:
                pid = await asyncio.to_thread(_ensure_server_sync, base)
                if await _wait_health():
                    return {"ok": True, "action": "server_restarted", "pid": pid, "sandbox_id": E2B_SANDBOX_ID}
            except Exception:
                pass

        if not (E2B_SNAPSHOT and E2B_API_KEY):
            return JSONResponse(
                {"ok": False, "action": "rebuild_not_configured", "sandbox_id": E2B_SANDBOX_ID},
                status_code=503,
            )
        old_base = upstream_base()
        try:
            sid, new_base, old_sid = await asyncio.to_thread(_rebuild_sync)
        except Exception as exc:
            return JSONResponse(
                {"ok": False, "action": "rebuild_failed", "error": f"{type(exc).__name__}: {exc}"},
                status_code=502,
            )
        E2B_SANDBOX_ID = sid
        E2B_PUBLIC_BASE = new_base
        healthy = await _wait_health(limit=40)
        if healthy:
            if old_sid and old_sid != sid:
                try:
                    await asyncio.to_thread(_kill_sandbox, old_sid)
                except Exception as exc:
                    log.warning("kill old sandbox failed: %s", exc)
            background_tasks.add_task(_render_env_update, sid, new_base)
        else:
            # New sandbox never became healthy: restore the old target and
            # delete the new one so it cannot become a zombie.
            E2B_SANDBOX_ID = old_sid
            E2B_PUBLIC_BASE = old_base
            try:
                await asyncio.to_thread(_kill_sandbox, sid)
            except Exception as exc:
                log.warning("kill failed sandbox failed: %s", exc)
        return JSONResponse(
            {
                "ok": healthy,
                "action": "rebuilt",
                "sandbox_id": sid if healthy else old_sid,
                "base": new_base if healthy else old_base,
            },
            status_code=200 if healthy else 504,
        )


@app.get("/admin/tick")
async def admin_tick_get(request: Request, background_tasks: BackgroundTasks):
    return await admin_tick(request, background_tasks)


@app.post("/admin/pause")
async def admin_pause(request: Request):
    global _sandbox_paused
    if not _tick_ok(request):
        raise HTTPException(status_code=401, detail="unauthorized")
    async with _sandbox_lock:
        try:
            _sandbox_paused = bool(await asyncio.to_thread(_pause_sandbox))
        except Exception as exc:
            return JSONResponse({"ok": False, "error": f"{type(exc).__name__}: {exc}"}, status_code=502)
    return {"ok": True, "action": "paused", "paused": _sandbox_paused, "sandbox_id": E2B_SANDBOX_ID}


@app.post("/admin/wake")
async def admin_wake(request: Request):
    global _sandbox_paused
    if not _tick_ok(request):
        raise HTTPException(status_code=401, detail="unauthorized")
    async with _sandbox_lock:
        try:
            await asyncio.to_thread(_wake_sandbox)
        except Exception as exc:
            return JSONResponse({"ok": False, "error": f"{type(exc).__name__}: {exc}"}, status_code=502)
        healthy = await _wait_health(limit=20)
        if healthy:
            _sandbox_paused = False
        _touch()
    return {"ok": healthy, "action": "woke", "healthy": healthy, "sandbox_id": E2B_SANDBOX_ID}

