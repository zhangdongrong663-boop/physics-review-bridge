from pathlib import Path

p = Path('app.py')
s = p.read_text()
marker = '''@app.get("/admin/tick")
async def admin_tick_get(request: Request, background_tasks: BackgroundTasks):
    return await admin_tick(request, background_tasks)


def _kill_desktop_sandbox(sid: str) -> None:'''
replacement = '''@app.get("/admin/tick")
async def admin_tick_get(request: Request, background_tasks: BackgroundTasks):
    return await admin_tick(request, background_tasks)


@app.post("/admin/deploy")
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


def _kill_desktop_sandbox(sid: str) -> None:'''
if marker not in s:
    print('marker not found')
    raise SystemExit(1)
s = s.replace(marker, replacement, 1)
p.write_text(s)
print('inserted')
