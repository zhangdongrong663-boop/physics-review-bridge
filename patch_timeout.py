from pathlib import Path

p = Path('app.py')
s = p.read_text()
replacements = [
    (
        '''            handle = sbx.commands.run(
                "/home/user/venv/bin/python server.py",
                background=True,
                cwd="/home/user/physics-review",
                envs={"PUBLIC_BASE_URL": base, "BRIDGE_TOKEN": BRIDGE_TOKEN},
                timeout=3600,
            )''',
        '''            handle = sbx.commands.run(
                "/home/user/venv/bin/python server.py",
                background=True,
                cwd="/home/user/physics-review",
                envs=_server_env(base),
                timeout=0,
            )'''
    ),
    (
        '''    handle = sbx.commands.run(
        "/home/user/venv/bin/python server.py",
        background=True,
        cwd="/home/user/physics-review",
        envs=_server_env(base),
        timeout=3600,
    )''',
        '''    handle = sbx.commands.run(
        "/home/user/venv/bin/python server.py",
        background=True,
        cwd="/home/user/physics-review",
        envs=_server_env(base),
        timeout=0,
    )'''
    ),
    (
        '''            sbx.commands.run(
                "/home/user/venv/bin/python local_proxy.py",
                background=True,
                cwd="/home/user/physics-review",
                envs={"GEMINI_UPSTREAM_PROXY": GEMINI_UPSTREAM_PROXY, "LOCAL_PROXY_PORT": "18080"},
                timeout=3600,
            )''',
        '''            sbx.commands.run(
                "/home/user/venv/bin/python local_proxy.py",
                background=True,
                cwd="/home/user/physics-review",
                envs={"GEMINI_UPSTREAM_PROXY": GEMINI_UPSTREAM_PROXY, "LOCAL_PROXY_PORT": "18080"},
                timeout=0,
            )'''
    ),
    (
        '''        sbx.commands.run(
            "/home/user/venv/bin/python server.py",
            background=True,
            cwd="/home/user/physics-review",
            envs=_server_env(new_base),
            timeout=3600,
        )''',
        '''        sbx.commands.run(
            "/home/user/venv/bin/python server.py",
            background=True,
            cwd="/home/user/physics-review",
            envs=_server_env(new_base),
            timeout=0,
        )'''
    ),
]
changed = False
for old, new in replacements:
    if old in s:
        s = s.replace(old, new, 1)
        changed = True
    else:
        print('missing pattern:', old.splitlines()[0])
p.write_text(s)
Path('/tmp/changed').write_text('1' if changed else '0')
print('changed=', changed)
