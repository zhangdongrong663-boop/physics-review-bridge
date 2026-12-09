from pathlib import Path

p = Path("app.py")
s = p.read_text()

marker = '''def _pause_sandbox() -> bool:
    from e2b import Sandbox
'''
helper = '''def _ensure_proxy_sync(sbx) -> None:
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
'''
assert marker in s, "server_env marker missing"
s = s.replace(marker, helper, 1)

s = s.replace(
    '''    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n    sbx.set_timeout(3600)\n    return True\n\n\ndef _touch''',
    '''    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n    _ensure_proxy_sync(sbx)\n    sbx.set_timeout(3600)\n    return True\n\n\ndef _touch''',
    1,
)
s = s.replace(
    '''    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n    sbx.set_timeout(3600)\n    return True\n\n\ndef _ensure_server_sync''',
    '''    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n    _ensure_proxy_sync(sbx)\n    sbx.set_timeout(3600)\n    return True\n\n\ndef _ensure_server_sync''',
    1,
)
s = s.replace(
    '''    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n    handle = sbx.commands.run(\n        "/home/user/venv/bin/python server.py",''',
    '''    sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n    _ensure_proxy_sync(sbx)\n    handle = sbx.commands.run(\n        "/home/user/venv/bin/python server.py",''',
    1,
)

old_rebuild = '''        if GEMINI_UPSTREAM_PROXY:\n            sbx.commands.run(\n                "/home/user/venv/bin/python local_proxy.py",\n                background=True,\n                cwd="/home/user/physics-review",\n                envs={"GEMINI_UPSTREAM_PROXY": GEMINI_UPSTREAM_PROXY, "LOCAL_PROXY_PORT": "18080"},\n                timeout=0,\n            )\n'''
assert old_rebuild in s, "rebuild proxy block missing"
s = s.replace(old_rebuild, "        _ensure_proxy_sync(sbx)\n", 1)

old_start = '''        def start_server():\n            sbx = Sandbox.connect(E2B_SANDBOX_ID, timeout=3600)\n            handle = sbx.commands.run(\n                "/home/user/venv/bin/python server.py",\n                background=True,\n                cwd="/home/user/physics-review",\n                envs=_server_env(base),\n                timeout=0,\n            )\n            return getattr(handle, "pid", None)\n'''
new_start = '''        def start_server():\n            return _ensure_server_sync(base)\n'''
assert old_start in s, "admin start_server block missing"
s = s.replace(old_start, new_start, 1)

s = s.replace(
    '''"ps aux | grep -E 'server.py|uvicorn' | grep -v grep; echo '---'; "''',
    '''"ps aux | grep -E 'server.py|uvicorn|local_proxy.py' | grep -v grep; echo '---'; "''',
    1,
)

p.write_text(s)
print("patched")
