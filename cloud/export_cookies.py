import json
import time
import urllib.request
from pathlib import Path

import websocket

PORT = 9222
OUT = Path("/home/user/gemini_cookies.txt")


def targets():
    for _ in range(30):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json", timeout=3) as resp:
                return json.loads(resp.read().decode())
        except Exception:
            time.sleep(1)
    raise RuntimeError("Chrome CDP is not reachable")


def main():
    items = targets()
    pages = [t for t in items if t.get("type") == "page"]
    target = next((t for t in pages if "gemini.google.com" in (t.get("url") or "")), None)
    if target is None and pages:
        target = pages[0]
    if target is None:
        raise RuntimeError("No Chrome page target")

    ws = websocket.create_connection(
        target["webSocketDebuggerUrl"], timeout=15, suppress_origin=True
    )
    try:
        seq = 0

        def call(method, params=None):
            nonlocal seq
            seq += 1
            ws.send(json.dumps({"id": seq, "method": method, "params": params or {}}))
            while True:
                msg = json.loads(ws.recv())
                if msg.get("id") == seq:
                    if "error" in msg:
                        raise RuntimeError(str(msg["error"]))
                    return msg.get("result") or {}

        cookies = []
        for method in ("Storage.getCookies", "Network.getAllCookies"):
            try:
                result = call(method)
                cookies = result.get("cookies") or []
                if cookies:
                    break
            except Exception:
                continue
        if not cookies:
            raise RuntimeError("Chrome returned no cookies")

        picked = []
        for c in cookies:
            domain = c.get("domain") or ""
            if "google" not in domain and "gemini" not in domain:
                continue
            expires = c.get("expires")
            try:
                expires = int(float(expires)) if expires and float(expires) > 0 else 0
            except Exception:
                expires = 0
            picked.append(
                {
                    "domain": domain,
                    "path": c.get("path") or "/",
                    "secure": bool(c.get("secure")),
                    "expires": expires,
                    "name": c.get("name") or "",
                    "value": c.get("value") or "",
                }
            )
        if not picked:
            raise RuntimeError("No Google/Gemini cookies found")

        auth_names = {
            "SID", "HSID", "SSID", "APISID", "SAPISID",
            "__Secure-1PSID", "__Secure-3PSID",
            "__Secure-1PSIDTS", "__Secure-3PSIDTS",
        }
        if not any(c["name"] in auth_names for c in picked):
            raise RuntimeError("Google 登录状态不完整：未找到 SID/PSID 等登录 cookie，请确认已登录 Gemini")

        lines = ["# Netscape HTTP Cookie File", ""]
        for c in picked:
            flag = "TRUE" if c["domain"].startswith(".") else "FALSE"
            secure = "TRUE" if c["secure"] else "FALSE"
            lines.append(
                "\t".join(
                    [
                        c["domain"],
                        flag,
                        c["path"],
                        secure,
                        str(c["expires"]),
                        c["name"],
                        c["value"],
                    ]
                )
            )
        OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"COOKIES={len(picked)} FILE={OUT}")
    finally:
        try:
            ws.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
