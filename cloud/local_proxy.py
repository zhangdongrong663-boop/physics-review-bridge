"""Local HTTP CONNECT relay that forwards through an authenticated SOCKS5 proxy.

Chromium cannot use SOCKS5 with username/password, so the browser points at
127.0.0.1:<port> and this relay authenticates upstream for it.
"""

import asyncio
import os
import struct
from urllib.parse import unquote, urlparse

UPSTREAM = os.environ.get("GEMINI_UPSTREAM_PROXY", "").strip()
UP = urlparse(UPSTREAM if "://" in UPSTREAM else "socks5://" + UPSTREAM)
UP_USER = unquote(UP.username or "")
UP_PASS = unquote(UP.password or "")
LISTEN_PORT = int(os.environ.get("LOCAL_PROXY_PORT", "18080"))


async def socks_connect(host: str, port: int):
    reader, writer = await asyncio.open_connection(UP.hostname, UP.port)
    methods = b"\x00\x02" if UP_USER else b"\x00"
    writer.write(b"\x05" + bytes([len(methods)]) + methods)
    await writer.drain()
    _, method = await reader.readexactly(2)
    if method == 0x02:
        user = UP_USER.encode()
        password = UP_PASS.encode()
        writer.write(b"\x01" + bytes([len(user)]) + user + bytes([len(password)]) + password)
        await writer.drain()
        _, status = await reader.readexactly(2)
        if status != 0:
            raise RuntimeError("socks5 auth failed")
    elif method != 0x00:
        raise RuntimeError("socks5 no acceptable auth method")

    name = host.encode()
    writer.write(b"\x05\x01\x00\x03" + bytes([len(name)]) + name + struct.pack(">H", port))
    await writer.drain()
    reply = await reader.readexactly(4)
    if reply[1] != 0:
        raise RuntimeError(f"socks5 connect failed code={reply[1]}")
    atyp = reply[3]
    if atyp == 0x01:
        await reader.readexactly(4)
    elif atyp == 0x03:
        length = (await reader.readexactly(1))[0]
        await reader.readexactly(length)
    elif atyp == 0x04:
        await reader.readexactly(16)
    await reader.readexactly(2)
    return reader, writer


async def pump(src, dst):
    try:
        while True:
            chunk = await src.read(65536)
            if not chunk:
                break
            dst.write(chunk)
            await dst.drain()
    except Exception:
        pass
    finally:
        try:
            dst.close()
        except Exception:
            pass


async def handle(reader, writer):
    upstream_reader = upstream_writer = None
    try:
        request_line = await reader.readline()
        if not request_line:
            return
        parts = request_line.split()
        if len(parts) < 2 or parts[0] != b"CONNECT":
            writer.write(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
            await writer.drain()
            return
        target = parts[1].decode()
        host, _, port = target.rpartition(":")
        while True:
            header = await reader.readline()
            if header in (b"\r\n", b"\n", b""):
                break
        upstream_reader, upstream_writer = await socks_connect(host, int(port))
        writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        await writer.drain()
        await asyncio.gather(
            pump(reader, upstream_writer),
            pump(upstream_reader, writer),
        )
    except Exception:
        try:
            writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
            await writer.drain()
        except Exception:
            pass
    finally:
        for w in (writer, upstream_writer):
            if w is not None:
                try:
                    w.close()
                except Exception:
                    pass


async def main():
    server = await asyncio.start_server(handle, "127.0.0.1", LISTEN_PORT)
    print(f"relay listening on 127.0.0.1:{LISTEN_PORT}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    if not UP.hostname:
        raise SystemExit("GEMINI_UPSTREAM_PROXY is not set")
    asyncio.run(main())
