import asyncio
import json
import logging
import os
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import quote, urlparse

import httpx
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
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
IDLE_PAUSE_SECONDS = int(os.environ.get("IDLE_PAUSE_SECONDS", "0"))
_keepalive_task: asyncio.Task | None = None
LOGIN_TTL_SECONDS = int(os.environ.get("LOGIN_TTL_SECONDS", "900"))
CLOUD_DIR = Path(__file__).resolve().parent / "cloud"
_alerted_pause_at = ""
_last_activity = time.time()
_sandbox_paused = False
_sandbox_lock = asyncio.Lock()
_login_lock = asyncio.Lock()
_login_sessions: dict[str, dict] = {}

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


async def _keepalive_loop() -> None:
    """Renew the E2B sandbox and repair the local server every minute."""
    await asyncio.sleep(20)
    while True:
        try:
            if not _sandbox_paused:
                if await _health_ok():
                    await asyncio.to_thread(_renew_sandbox)
                else:
                    async with _sandbox_lock:
                        if not await _health_ok():
                            base = upstream_base()
                            if base and E2B_SANDBOX_ID:
                                try:
                                    await asyncio.to_thread(_wake_sandbox)
                                except Exception as exc:
                                    log.warning("keepalive wake failed: %s", exc)
                                try:
                                    await asyncio.to_thread(_ensure_server_sync, base)
                                except Exception as exc:
                                    log.warning("keepalive ensure failed: %s", exc)
                                if not await _wait_health(limit=15):
                                    log.warning("keepalive: E2B still unhealthy; rebuilding")
                                    if await _rebuild_chain():
                                        log.info("keepalive: rebuilt sandbox %s", E2B_SANDBOX_ID)
                                    else:
                                        log.warning("keepalive: rebuild failed")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("keepalive loop error: %s", exc)
        await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _keepalive_task
    app.state.client = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=15.0, read=None, write=30.0, pool=None),
        follow_redirects=False,
    )
    log.info("bridge starting; e2b=%s sandbox=%s", upstream_base(), E2B_SANDBOX_ID)
    if not BRIDGE_TOKEN:
        log.warning("BRIDGE_TOKEN is empty; public endpoints are unauthenticated")
    _keepalive_task = asyncio.create_task(_keepalive_loop())
    try:
        yield
    finally:
        if _keepalive_task is not None:
            _keepalive_task.cancel()
            try:
                await _keepalive_task
            except asyncio.CancelledError:
                pass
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
            return _ensure_server_sync(base)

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
            "ps aux | grep -E 'server.py|uvicorn|local_proxy.py' | grep -v grep; echo '---'; "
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


def _ensure_proxy_sync(sbx) -> None:
    """Start local_proxy.py when GEMINI_UPSTREAM_PROXY is configured and it is missing."""
    if not GEMINI_UPSTREAM_PROXY:
        return
    try:
        check = sbx.commands.run("pgrep -f '[l]ocal_proxy.py' || true", timeout=10)
        if (check.stdout or "").strip():
            return
    except Exception:
        pass
    sbx.commands.run(
        "/home/user/venv/bin/python local_proxy.py",
        background=True,
        cwd="/home/user/physics-review",
        envs={"GEMINI_UPSTREAM_PROXY": GEMINI_UPSTREAM_PROXY, "LOCAL_PROXY_PORT": "18080"},
        timeout=0,
    )


def _pause_sandbox() -> bool:
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    return bool(sbx.pause())


def _wake_sandbox() -> bool:
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    _ensure_proxy_sync(sbx)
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
            if await _rebuild_chain():
                _touch()
            return
        if await _wait_health(limit=20):
            _sandbox_paused = False
            _touch()
        else:
            log.warning("wake produced unhealthy sandbox; rebuilding")
            if await _rebuild_chain():
                _touch()


def _renew_sandbox() -> bool:
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    _ensure_proxy_sync(sbx)
    sbx.set_timeout(3600)
    return True


def _ensure_server_sync(base: str):
    from e2b import Sandbox

    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
    _ensure_proxy_sync(sbx)
    try:
        sbx.files.write("/home/user/physics-review/public_base_url.txt", base)
    except Exception as exc:
        log.warning("write public_base_url failed: %s", exc)
    handle = sbx.commands.run(
        "/home/user/venv/bin/python server.py",
        background=True,
        cwd="/home/user/physics-review",
        envs=_server_env(base),
        timeout=0,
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
        E2B_SNAPSHOT,
        timeout=3600,
        network={"allow_public_traffic": True},
        lifecycle={
            "on_timeout": {"action": "pause", "mode": "full"},
            "auto_resume": True,
        },
    )
    sid = sbx.sandbox_id
    new_base = f"https://8000-{sid}.e2b.app"
    try:
        sbx.commands.run(
            "pkill -f '[l]ocal_proxy.py' || true; pkill -f '[p]ython server.py' || true; sleep 1; true",
            timeout=30,
        )
        _ensure_proxy_sync(sbx)
        try:
            sbx.files.write("/home/user/physics-review/public_base_url.txt", new_base)
        except Exception as exc:
            log.warning("write public_base_url failed in rebuild: %s", exc)
        sbx.commands.run(
            "/home/user/venv/bin/python server.py",
            background=True,
            cwd="/home/user/physics-review",
            envs=_server_env(new_base),
            timeout=0,
        )
        return sid, new_base, old_sid
    except Exception:
        try:
            sbx.kill()
        except Exception:
            pass
        raise


def _render_env_set(updates: dict[str, str]) -> None:
    if not (RENDER_API_KEY and RENDER_SERVICE_ID) or not updates:
        return
    import urllib.request

    headers = {"Authorization": "Bearer " + RENDER_API_KEY, "Content-Type": "application/json"}
    url = f"https://api.render.com/v1/services/{RENDER_SERVICE_ID}/env-vars"
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=30) as resp:
        items = json.loads(resp.read())
    envs = {i["envVar"]["key"]: i["envVar"]["value"] for i in items}
    envs.update(updates)
    body = json.dumps([{"key": k, "value": v} for k, v in envs.items()]).encode()
    req = urllib.request.Request(url, data=body, method="PUT", headers=headers)
    with urllib.request.urlopen(req, timeout=30):
        pass


def _render_env_update(sid: str, base: str) -> None:
    _render_env_set({"E2B_SANDBOX_ID": sid, "E2B_PUBLIC_BASE": base})


async def _rebuild_chain() -> bool:
    """Rebuild a dead sandbox from the configured snapshot and switch to it."""
    global E2B_SANDBOX_ID, E2B_PUBLIC_BASE, _sandbox_paused
    if not (E2B_SNAPSHOT and E2B_API_KEY):
        log.warning("rebuild skipped: E2B_SNAPSHOT or E2B_API_KEY missing")
        return False
    old_sid = E2B_SANDBOX_ID
    try:
        sid, new_base, old_sid = await asyncio.to_thread(_rebuild_sync)
    except Exception as exc:
        log.warning("rebuild failed: %s", exc)
        return False
    E2B_SANDBOX_ID = sid
    E2B_PUBLIC_BASE = new_base
    if not await _wait_health(limit=40):
        log.warning("rebuild produced unhealthy sandbox %s", sid)
        return False
    _sandbox_paused = False
    if old_sid and old_sid != sid:
        await asyncio.to_thread(_kill_sandbox, old_sid)
    try:
        await asyncio.to_thread(_render_env_update, sid, new_base)
    except Exception as exc:
        log.warning("rebuild env update failed: %s", exc)
    return True


def _render_env_update_snapshot(snapshot_id: str) -> None:
    _render_env_set({"E2B_SNAPSHOT": snapshot_id})


def _cloud_file(name: str) -> str:
    return (CLOUD_DIR / name).read_text(encoding="utf-8")


def _start_cloud_login_sync() -> dict:
    from e2b_desktop import Sandbox

    if not GEMINI_UPSTREAM_PROXY:
        raise RuntimeError("GEMINI_UPSTREAM_PROXY is not configured")
    sbx = Sandbox.create(
        timeout=LOGIN_TTL_SECONDS,
        resolution=(1280, 900),
        network={"allow_public_traffic": True},
    )
    sid = sbx.sandbox_id
    try:
        sbx.files.write("/home/user/local_proxy.py", _cloud_file("local_proxy.py"))
        sbx.files.write("/home/user/export_cookies.py", _cloud_file("export_cookies.py"))
        install = sbx.commands.run(
            "python3 -m pip install --quiet websocket-client 2>&1 | tail -3",
            timeout=120,
        )
        if install.exit_code != 0:
            raise RuntimeError(f"websocket-client install failed: {install.stderr[:300]}")
        sbx.commands.run(
            "python3 /home/user/local_proxy.py",
            background=True,
            envs={"GEMINI_UPSTREAM_PROXY": GEMINI_UPSTREAM_PROXY, "LOCAL_PROXY_PORT": "18080"},
            timeout=LOGIN_TTL_SECONDS,
        )
        time.sleep(2)
        sbx.commands.run("pkill -f '[c]hrome.*gemini-login' || true", timeout=15)
        sbx.commands.run(
            "google-chrome --no-sandbox --disable-dev-shm-usage --no-first-run "
            "--no-default-browser-check --remote-debugging-port=9222 "
            "--remote-debugging-address=127.0.0.1 --remote-allow-origins=* "
            "--user-data-dir=/home/user/gemini-login-profile "
            "--proxy-server=http://127.0.0.1:18080 "
            "--lang=zh-CN https://gemini.google.com/app",
            background=True,
            timeout=LOGIN_TTL_SECONDS,
        )
        for _ in range(30):
            probe = sbx.commands.run(
                "curl -fsS http://127.0.0.1:9222/json/version >/dev/null && echo ready || true",
                timeout=10,
            )
            if "ready" in probe.stdout:
                break
            time.sleep(1)
        else:
            raise RuntimeError("Chrome CDP did not start")
        sbx.stream.start(require_auth=True)
        url = sbx.stream.get_url(auth_key=sbx.stream.get_auth_key())
        login_id = sid
        return {
            "login_id": login_id,
            "sandbox_id": sid,
            "url": url,
            "expires_in": LOGIN_TTL_SECONDS,
        }
    except Exception:
        try:
            sbx.kill()
        except Exception:
            pass
        raise


def _review_cookie_count(cookie_text: str) -> int:
    return sum(
        1
        for line in cookie_text.splitlines()
        if line and not line.startswith("#") and len(line.split("\t")) == 7
    )


def _finish_cloud_login_sync(login_id: str) -> dict:
    global _last_activity
    from e2b import Sandbox as E2BSandbox
    from e2b_desktop import Sandbox as DesktopSandbox

    sess = _login_sessions.get(login_id)
    sid = (sess or {}).get("sandbox_id") or login_id
    if not sid.startswith("i"):
        raise RuntimeError("登录会话不存在或已过期，请重新开始")
    desktop = None
    try:
        desktop = DesktopSandbox.connect(sid, timeout=LOGIN_TTL_SECONDS)
        exported = desktop.commands.run("python3 /home/user/export_cookies.py", timeout=90)
        if exported.exit_code != 0:
            raise RuntimeError((exported.stderr or exported.stdout or "cookie export failed")[:500])
        cookie_text = desktop.files.read("/home/user/gemini_cookies.txt")
        count = _review_cookie_count(cookie_text)
        if count < 10:
            raise RuntimeError(
                f"只导出 {count} 条 cookie，未检测到完整 Google 登录状态；请先在云端浏览器中完成登录"
            )
        if not E2B_SANDBOX_ID:
            raise RuntimeError("review sandbox is not configured")
        review = E2BSandbox.connect(E2B_SANDBOX_ID, timeout=3600)
        review.files.write("/home/user/physics-review/cookies.txt", cookie_text)
        try:
            base = upstream_base()
            if base:
                httpx.post(
                    base + "/admin/resume",
                    headers=internal_headers(),
                    timeout=30.0,
                )
        except Exception as exc:
            log.warning("clear review login pause failed: %s", exc)

        snapshot_id = ""
        try:
            running = review.commands.run(
                "pgrep -af '[c]hrome.*gemini-profile' || true", timeout=15
            )
            if not running.stdout.strip():
                snap = review.create_snapshot(
                    name=f"physics-review-profile-{time.strftime('%Y%m%d-%H%M')}",
                    mode="filesystem",
                )
                snapshot_id = getattr(snap, "snapshot_id", "") or str(snap)
        except Exception as exc:
            log.warning("cloud snapshot after login failed: %s", exc)
        _last_activity = time.time()
        return {
            "ok": True,
            "login_id": login_id,
            "cookies": count,
            "snapshot": snapshot_id,
            "sandbox_id": E2B_SANDBOX_ID,
        }
    finally:
        try:
            if desktop is not None:
                desktop.kill()
        except Exception:
            pass
        _login_sessions.pop(login_id, None)


LOGIN_PAGE_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>物理导师 · 云端 Gemini 登录</title>
<style>
body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;max-width:760px;margin:48px auto;padding:0 20px;line-height:1.65;color:#18212b;background:#fbfcfe}
h1{font-size:24px;margin-bottom:8px}.muted{color:#65758b}.card{border:1px solid #dce3ec;border-radius:14px;padding:22px;background:#fff;box-shadow:0 8px 30px rgba(24,33,43,.05)}
button{border:0;border-radius:10px;padding:11px 18px;font-size:15px;cursor:pointer;margin:6px 8px 6px 0}
#start{background:#1457d9;color:#fff}#finish{background:#0b8f5a;color:#fff}button:disabled{opacity:.5;cursor:not-allowed}
a{color:#1457d9}pre{white-space:pre-wrap;background:#f3f6fa;border-radius:10px;padding:12px;font-size:13px}
</style>
</head>
<body>
<h1>大学物理本质导师 · 云端 Gemini 登录</h1>
<p class="muted">登录过程完全在云端桌面里完成，不需要本机 Chrome。登录成功后，桥会自动导出 cookie、上传到复审沙箱并刷新快照。</p>
<div class="card">
  <button id="start">开始云端登录</button>
  <button id="finish" disabled>我已完成登录，保存</button>
  <p id="status" class="muted">尚未开始。</p>
  <p id="link" hidden><a id="vnc" target="_blank" rel="noopener">打开云端浏览器（新标签页）</a></p>
  <pre id="detail" hidden></pre>
</div>
<script>
const token = new URLSearchParams(location.search).get('token') || '';
let loginId = '';
const $ = (id) => document.getElementById(id);
async function api(path, body) {
  const r = await fetch(path + '?token=' + encodeURIComponent(token), {
    method: 'POST', headers: {'content-type': 'application/json'},
    body: JSON.stringify(body || {})
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.detail || data.error || ('HTTP ' + r.status));
  return data;
}
$('start').onclick = async () => {
  $('start').disabled = true; $('finish').disabled = true;
  $('status').textContent = '正在创建云端桌面（约 10–20 秒）…';
  $('detail').hidden = true;
  try {
    const data = await api('/admin/login/start');
    loginId = data.login_id;
    $('vnc').href = data.url;
    $('link').hidden = false;
    $('finish').disabled = false;
    $('status').textContent = '云端浏览器已就绪。请在新标签页里登录 Google/Gemini，确认能看到 Gemini 输入框后，再回来点“我已完成登录，保存”。';
  } catch (e) {
    $('status').textContent = '启动失败：' + e.message;
    $('start').disabled = false;
  }
};
$('finish').onclick = async () => {
  if (!loginId) return;
  $('finish').disabled = true;
  $('status').textContent = '正在导出登录状态并上传到复审沙箱（约 10–30 秒）…';
  try {
    const data = await api('/admin/login/finish', {login_id: loginId});
    $('status').textContent = '登录已保存。';
    $('detail').hidden = false;
    $('detail').textContent = JSON.stringify(data, null, 2);
    $('start').disabled = false;
  } catch (e) {
    $('status').textContent = '保存失败：' + e.message;
    $('finish').disabled = false;
  }
};
</script>
</body>
</html>"""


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
            if IDLE_PAUSE_SECONDS > 0 and idle_seconds >= IDLE_PAUSE_SECONDS:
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
            try:
                await app.state.client.post(
                    new_base + "/admin/resume",
                    headers=internal_headers(),
                    timeout=30.0,
                )
                _sandbox_paused = False
            except Exception as exc:
                log.warning("clear inherited pause after rebuild failed: %s", exc)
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


@app.post("/admin/deploy")
async def admin_deploy(request: Request):
    """Trigger a Render deploy, deduplicating retries for the same commit."""
    if not _tick_ok(request):
        raise HTTPException(status_code=401, detail="unauthorized")
    if not (RENDER_API_KEY and RENDER_SERVICE_ID):
        raise HTTPException(status_code=503, detail="Render deploy is not configured")

    import urllib.request

    wanted = (request.query_params.get("commit") or "").strip().lower()
    url = f"https://api.render.com/v1/services/{RENDER_SERVICE_ID}/deploys"
    headers = {
        "Authorization": "Bearer " + RENDER_API_KEY,
        "Content-Type": "application/json",
    }
    body = json.dumps({"clearCache": "do_not_clear"}).encode()

    def call(uri: str, data: bytes | None = None, method: str = "GET") -> dict:
        req = urllib.request.Request(uri, data=data, method=method, headers=headers)
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read())

    def trigger() -> dict:
        if wanted:
            try:
                listing = call(url + "?limit=10")
            except Exception:
                listing = []
            for item in listing or []:
                deploy = item.get("deploy", item)
                commit = ((deploy.get("commit") or {}).get("id") or "").lower()
                if commit == wanted and deploy.get("status") in (
                    "queued",
                    "build_in_progress",
                    "update_in_progress",
                ):
                    return {"already_deploying": True, **deploy}
        return {"already_deploying": False, **call(url, body, "POST")}

    try:
        data = await asyncio.to_thread(trigger)
    except Exception as exc:
        return JSONResponse(
            {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
            status_code=502,
        )
    return {
        "ok": True,
        "already_deploying": bool(data.get("already_deploying")),
        "deploy_id": data.get("id"),
        "commit": (data.get("commit") or {}).get("id"),
        "status": data.get("status"),
    }


def _kill_desktop_sandbox(sid: str) -> None:
    if not sid:
        return
    from e2b_desktop import Sandbox

    try:
        Sandbox.connect(sid, timeout=60).kill()
    except Exception as exc:
        log.info("kill desktop sandbox %s ignored: %s", sid, exc)


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    require_auth(request)
    return HTMLResponse(LOGIN_PAGE_HTML, headers={"Cache-Control": "no-store"})


@app.post("/admin/login/start")
async def admin_login_start(request: Request):
    require_auth(request)
    async with _login_lock:
        now = time.time()
        for lid, sess in list(_login_sessions.items()):
            if now - float(sess.get("created") or 0) > LOGIN_TTL_SECONDS:
                await asyncio.to_thread(_kill_desktop_sandbox, sess.get("sandbox_id", ""))
                _login_sessions.pop(lid, None)
        if _login_sessions:
            for sess in list(_login_sessions.values()):
                await asyncio.to_thread(_kill_desktop_sandbox, sess.get("sandbox_id", ""))
            _login_sessions.clear()
        try:
            data = await asyncio.to_thread(_start_cloud_login_sync)
        except Exception as exc:
            return JSONResponse(
                {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
                status_code=502,
            )
        data["created"] = time.time()
        _login_sessions[data["login_id"]] = data
        return {
            "ok": True,
            "login_id": data["login_id"],
            "sandbox_id": data["sandbox_id"],
            "url": data["url"],
            "expires_in": data["expires_in"],
        }


@app.post("/admin/login/finish")
async def admin_login_finish(request: Request, background_tasks: BackgroundTasks):
    require_auth(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    login_id = str((body or {}).get("login_id") or "").strip()
    if not login_id:
        raise HTTPException(status_code=400, detail="login_id is required")
    async with _login_lock:
        try:
            data = await asyncio.to_thread(_finish_cloud_login_sync, login_id)
        except Exception as exc:
            return JSONResponse(
                {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
                status_code=502,
            )
    if data.get("snapshot"):
        background_tasks.add_task(_render_env_update_snapshot, data["snapshot"])
    return data


@app.post("/admin/snapshot")
async def admin_snapshot(request: Request, background_tasks: BackgroundTasks):
    if not _tick_ok(request):
        raise HTTPException(status_code=401, detail="unauthorized")
    if _sandbox_paused:
        return {"ok": True, "action": "paused", "snapshot": ""}
    if not E2B_SANDBOX_ID:
        raise HTTPException(status_code=503, detail="E2B sandbox is not configured")

    def snapshot() -> dict:
        from e2b import Sandbox

        review = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)
        running = review.commands.run(
            "pgrep -af '[c]hrome.*gemini-profile' || true", timeout=15
        )
        if running.stdout.strip():
            return {"ok": False, "action": "skipped", "reason": "chromium_running"}
        snap = review.create_snapshot(
            name=f"physics-review-profile-{time.strftime('%Y%m%d-%H%M')}",
            mode="filesystem",
        )
        snapshot_id = getattr(snap, "snapshot_id", "") or str(snap)
        return {"ok": True, "action": "snapshotted", "snapshot": snapshot_id}

    async with _sandbox_lock:
        try:
            data = await asyncio.to_thread(snapshot)
        except Exception as exc:
            return JSONResponse(
                {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
                status_code=502,
            )
    if data.get("snapshot"):
        background_tasks.add_task(_render_env_update_snapshot, data["snapshot"])
    return data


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

