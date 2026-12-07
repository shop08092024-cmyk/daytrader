"""Angel One SmartAPI WebSocket 2.0 (smart-stream): tick-by-tick prices, OI and 5-level depth.

Standard library only: a minimal RFC 6455 client (TLS, handshake, framing) plus the
SmartStream binary decoder. Read-only: it only subscribes to market data.

Packet layout (little-endian), as published in Angel One's smartapi-python SDK:
  0 mode(int8) 1 exchange(int8) 2..27 token(25 bytes, NUL-padded) 27 seq(int64) 35 exch_ts_ms(int64)
  43 ltp(int64, paise)                                   -> mode 1 (LTP)        ends at 51
  51 ltq 59 avg 67 volume 75 tbq(double) 83 tsq(double)
  91 open 99 high 107 low 115 close (int64, paise)       -> mode 2 (Quote)      ends at 123
  123 ltt 131 oi 139 oi_chg_pct(double)
  147 10 x [flag int16 (1 buy / 0 sell), qty int64, price int64, orders int16] = 200 bytes
  347 upper circuit 355 lower circuit 363 52w high 371 52w low -> mode 3 (SnapQuote) ends at 379
"""
import base64
import json
import os
import socket
import ssl
import struct
import threading
import time

HOST = "smartapisocket.angelone.in"
PATH = "/smart-stream"
EXCH = {"NSE": 1, "NFO": 2, "BSE": 3, "BFO": 4, "MCX": 5}
LTP, QUOTE, SNAP = 1, 2, 3


class WS:
    """The smallest WebSocket client that does the job (client frames masked, server frames not)."""

    def __init__(self, headers):
        raw = socket.create_connection((HOST, 443), timeout=15)
        self.sock = ssl.create_default_context().wrap_socket(raw, server_hostname=HOST)
        key = base64.b64encode(os.urandom(16)).decode()
        req = ["GET %s HTTP/1.1" % PATH, "Host: %s" % HOST, "Upgrade: websocket", "Connection: Upgrade",
               "Sec-WebSocket-Key: %s" % key, "Sec-WebSocket-Version: 13"]
        req += ["%s: %s" % kv for kv in headers.items()]
        self.sock.sendall(("\r\n".join(req) + "\r\n\r\n").encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("smart-stream closed during the handshake")
            resp += chunk
        head, self.buf = resp.split(b"\r\n\r\n", 1)
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise ConnectionError("smart-stream refused: %s" % head.decode("utf-8", "replace")[:300])
        self.sock.settimeout(40)
        self.wlock = threading.Lock()

    def send(self, data, opcode=1):
        if isinstance(data, str):
            data = data.encode()
        n = len(data)
        hdr = bytes([0x80 | opcode])
        if n < 126:
            hdr += bytes([0x80 | n])
        elif n < 65536:
            hdr += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            hdr += bytes([0x80 | 127]) + struct.pack(">Q", n)
        mask = os.urandom(4)
        body = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        with self.wlock:
            self.sock.sendall(hdr + mask + body)

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("smart-stream closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv(self):
        """-> (opcode, payload); reassembles fragmented messages, answers pings."""
        parts, first_op = [], None
        while True:
            b1, b2 = self._read(2)
            fin, op = b1 & 0x80, b1 & 0x0F
            n = b2 & 0x7F
            if n == 126:
                n = struct.unpack(">H", self._read(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._read(8))[0]
            mask = self._read(4) if b2 & 0x80 else None
            data = self._read(n)
            if mask:
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if op == 9:          # ping -> pong
                self.send(data, 10)
                continue
            if op == 10:
                continue
            if op == 8:
                raise ConnectionError("smart-stream sent close")
            if op != 0:
                first_op = op
            parts.append(data)
            if fin:
                return first_op, b"".join(parts)

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


def _i64(b, o):
    return struct.unpack_from("<q", b, o)[0]


def parse(b):
    """One binary SmartStream packet -> dict (prices in rupees)."""
    if len(b) < 51:
        return None
    mode, ex = b[0], b[1]
    tok = b[2:27].split(b"\x00", 1)[0].decode("ascii", "ignore")
    d = {"mode": mode, "ex": ex, "token": tok, "seq": _i64(b, 27), "ts": _i64(b, 35), "ltp": _i64(b, 43) / 100.0}
    if mode >= QUOTE and len(b) >= 123:
        d.update(ltq=_i64(b, 51), avg=_i64(b, 59) / 100.0, vol=_i64(b, 67),
                 tbq=struct.unpack_from("<d", b, 75)[0], tsq=struct.unpack_from("<d", b, 83)[0],
                 open=_i64(b, 91) / 100.0, high=_i64(b, 99) / 100.0, low=_i64(b, 107) / 100.0, close=_i64(b, 115) / 100.0)
    if mode >= SNAP and len(b) >= 379:
        d.update(ltt=_i64(b, 123), oi=_i64(b, 131), oi_chg=struct.unpack_from("<d", b, 139)[0])
        buy, sell = [], []
        for i in range(10):
            o = 147 + i * 20
            flag, qty, price, orders = struct.unpack_from("<hqqh", b, o)
            (buy if flag == 1 else sell).append([price / 100.0, qty, orders])
        d.update(buy=[x for x in buy if x[0] > 0], sell=[x for x in sell if x[0] > 0],
                 uc=_i64(b, 347) / 100.0, lc=_i64(b, 355) / 100.0)
    return d


class Stream:
    """Keeps one SmartStream connection alive and the latest packet of every subscribed token."""

    def __init__(self, creds):
        self.creds = creds          # callable -> dict(jwt, api_key, client_code, feed_token) or None
        self.data = {}              # (ex, token) -> latest dict
        self.want = {}              # (ex, token) -> mode
        self.sent = {}              # (ex, token) -> mode already subscribed on this connection
        self.lock = threading.Lock()
        self.ws = None
        self.status = "idle"
        self.error = None
        self.ticks = 0
        self.thread = None

    # -- public
    def subscribe(self, ex_tokens, mode):
        """ex_tokens: [("NSE"|"NFO", token)]. Upgrades the mode if a higher one is asked for."""
        new = []
        with self.lock:
            for ex, t in ex_tokens:
                k = (EXCH[ex], str(t))
                if self.want.get(k, 0) < mode:
                    self.want[k] = mode
                    new.append(k)
        if new:
            self._flush()
        self.start()

    def get(self, ex, token):
        return self.data.get((EXCH[ex], str(token)))

    def live(self):
        return self.status == "live"

    def start(self):
        if not self.thread:
            self.thread = threading.Thread(target=self._run, daemon=True)
            self.thread.start()

    # -- internals
    def _flush(self):
        ws = self.ws
        if not ws or self.status != "live":
            return
        with self.lock:
            todo = {}
            for k, m in self.want.items():
                if self.sent.get(k, 0) < m:
                    todo.setdefault(m, {}).setdefault(k[0], []).append(k[1])
        for mode, by_ex in todo.items():
            for ex, toks in by_ex.items():
                for i in range(0, len(toks), 200):
                    part = toks[i:i + 200]
                    msg = {"correlationID": "dtterm%02d" % mode, "action": 1,
                           "params": {"mode": mode, "tokenList": [{"exchangeType": ex, "tokens": part}]}}
                    ws.send(json.dumps(msg))
                    with self.lock:
                        for t in part:
                            self.sent[(ex, t)] = mode

    def _run(self):
        backoff = 2
        while True:
            c = self.creds()
            if not c:
                self.status = "waiting for login"
                time.sleep(5)
                continue
            try:
                self.status = "connecting"
                self.ws = WS({"Authorization": c["jwt"], "x-api-key": c["api_key"],
                              "x-client-code": c["client_code"], "x-feed-token": c["feed_token"]})
                self.status, self.error, backoff = "live", None, 2
                self.sent = {}
                self._flush()
                last_ping = time.time()
                while True:
                    if time.time() - last_ping > 10:
                        self.ws.send("ping")
                        last_ping = time.time()
                    try:
                        op, payload = self.ws.recv()
                    except socket.timeout:
                        continue
                    if op == 2:
                        d = parse(payload)
                        if d:
                            k = (d["ex"], d["token"])
                            prev = self.data.get(k)
                            if prev and d["mode"] < prev.get("mode", 0):
                                prev = dict(prev)
                                prev.update({x: d[x] for x in ("ltp", "ts", "seq")})
                                d = prev
                            d["rx"] = time.time()
                            self.data[k] = d
                            self.ticks += 1
                    elif op == 1:
                        txt = payload.decode("utf-8", "replace")
                        if txt != "pong" and "error" in txt.lower():
                            self.error = txt[:300]
            except Exception as e:  # noqa
                self.status, self.error = "reconnecting", str(e)
                if self.ws:
                    self.ws.close()
                self.ws = None
                time.sleep(backoff)
                backoff = min(60, backoff * 2)
