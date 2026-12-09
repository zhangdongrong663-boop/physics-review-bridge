from pathlib import Path

p = Path("app.py")
s = p.read_text()

old = '''@app.post("/admin/deploy")
async def admin_deploy(request: Request):
    """Trigger a Render deploy using the bridge's own Render API key."""
    if not _tick_ok(request):
        raise HTTPException(status_code=401, detail="unauthorized")
    if not (RENDER_API_KEY and RENDER_SERVICE_ID):
        raise HTTPException(status_code=503, detail="Render deploy is not configured")

    import urllib.request

    url = f"https://api.render.com/v1/services/{RENDER_SERVICE_ID}/deploys"
    headers = {
        "Authorization": "Bearer " + RENDER_API_KEY,
        "Content-Type": "application/json",
    }
    body = json.dumps({"clearCache": "do_not_clear"}).encode()

    def trigger() -> dict:
        req = urllib.request.Request(url, data=body, method="POST", headers=headers)
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read())

    try:
        data = await asyncio.to_thread(trigger)
    except Exception as exc:
        return JSONResponse(
            {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
            status_code=502,
        )
    return {
        "ok": True,
        "deploy_id": data.get("id"),
        "commit": (data.get("commit") or {}).get("id"),
        "status": data.get("status"),
    }
'''

new = '''@app.post("/admin/deploy")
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
'''

assert old in s, "admin_deploy block missing"
s = s.replace(old, new, 1)
p.write_text(s)
print("patched")
