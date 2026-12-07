"""Angel One SmartAPI client: read-only market data (quotes, candles, option Greeks).

Credentials live in angel_config.json next to this file (you fill it in yourself):
  api_key      - from smartapi.angelbroking.com > My Profile > My Apps
  client_code  - your Angel One client ID
  mpin         - your 4-digit login PIN
  totp_secret  - the text key shown under the QR code on smartapi "Enable TOTP"

This module never places, modifies or cancels orders. It only calls the
login, quote, candle and option-Greek endpoints.
"""
import base64
import datetime
import hashlib
import hmac
import json
import os
import socket
import struct
import threading
import time
import urllib.error
import urllib.request
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
CFG = os.path.join(HERE, "angel_config.json")
CACHE = os.path.join("/tmp" if os.environ.get("VERCEL") else HERE, "cache")  # Vercel: only /tmp is writable
BASE = "https://apiconnect.angelone.in"
MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
FIELDS = ("api_key", "client_code", "mpin", "totp_secret")
IST = datetime.timedelta(hours=5, minutes=30)

# Yahoo index symbol -> Angel NSE index token (from the scrip master, instrumenttype AMXIDX)
INDEX_TOKENS = {"^NSEI": "99926000", "^NSEBANK": "99926009", "^CNXIT": "99926008", "^CNXPSUBANK": "99926025",
                "^CNXFIN": "99926037", "^CNXPHARMA": "99926023", "^CNXAUTO": "99926029", "^CNXFMCG": "99926021",
                "^CNXMETAL": "99926030", "^CNXENERGY": "99926020", "^CNXREALTY": "99926018", "^CNXINFRA": "99926019",
                "INDIAVIX": "99926017"}
# F&O index underlyings -> spot index token
UNDERLYING_INDEX = {"NIFTY": "99926000", "BANKNIFTY": "99926009", "FINNIFTY": "99926037", "MIDCPNIFTY": "99926074",
                    "NIFTYNXT50": "99926013"}


def now_ist():
    return datetime.datetime.utcnow() + IST


def totp(secret, t=None):
    """RFC 6238, 30 s, 6 digits, SHA-1 (what Angel One's TOTP uses)."""
    key = secret.strip().replace(" ", "").upper()
    key += "=" * (-len(key) % 8)
    k = base64.b32decode(key)
    counter = int((t or time.time()) // 30)
    h = hmac.new(k, struct.pack(">Q", counter), hashlib.sha1).digest()
    o = h[-1] & 0x0F
    return "%06d" % ((struct.unpack(">I", h[o:o + 4])[0] & 0x7FFFFFFF) % 1000000)


def _local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("10.255.255.255", 1))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def _mac():
    n = uuid.getnode()
    return ":".join("%02x" % ((n >> s) & 0xFF) for s in range(40, -1, -8))


class AngelError(Exception):
    pass


# ------------------------------------------------------------------ instrument master
class Master:
    def __init__(self):
        self.ready = False
        self.lock = threading.Lock()

    def load(self):
        with self.lock:
            if self.ready:
                return
            os.makedirs(CACHE, exist_ok=True)
            path = os.path.join(CACHE, "scripmaster.json")
            fresh = os.path.exists(path) and (now_ist().date() == datetime.datetime.fromtimestamp(os.path.getmtime(path)).date())
            if not fresh:
                req = urllib.request.Request(MASTER_URL, headers={"User-Agent": "Mozilla/5.0"})
                raw = urllib.request.urlopen(req, timeout=180).read()
                with open(path, "wb") as f:
                    f.write(raw)
            with open(path, "rb") as f:
                rows = json.loads(f.read())
            eq, fno, nfo_sym, nfo_meta = {}, {}, {}, {}
            today = now_ist().date()
            for r in rows:
                seg, it = r["exch_seg"], r["instrumenttype"]
                if seg == "NSE" and r["symbol"].endswith("-EQ"):
                    eq[r["name"]] = r["token"]
                elif seg == "NFO" and it in ("FUTSTK", "FUTIDX", "OPTSTK", "OPTIDX"):
                    try:
                        exp = datetime.datetime.strptime(r["expiry"], "%d%b%Y").date()
                    except ValueError:
                        continue
                    if exp < today or "NSETEST" in r["name"]:
                        continue
                    nfo_sym[r["symbol"]] = r["token"]
                    nfo_meta[r["symbol"]] = (r["name"], exp.isoformat(), float(r["strike"]) / 100.0,
                                             "FUT" if it.startswith("FUT") else r["symbol"][-2:], int(float(r["lotsize"])), r["token"])
                    u = fno.setdefault(r["name"], {"futs": [], "opts": {}, "lot": int(float(r["lotsize"])),
                                                   "index": it.endswith("IDX")})
                    if it.startswith("FUT"):
                        u["futs"].append((exp.isoformat(), r["token"], r["symbol"]))
                    else:
                        u["opts"].setdefault(exp.isoformat(), []).append(
                            (float(r["strike"]) / 100.0, r["symbol"][-2:], r["token"], r["symbol"], r["expiry"]))
            for u in fno.values():
                u["futs"].sort()
            self.eq, self.fno, self.nfo_sym, self.nfo_meta = eq, fno, nfo_sym, nfo_meta
            self.eq_by_token = {v: k for k, v in eq.items()}
            self.ready = True


# ------------------------------------------------------------------ the client
class Angel:
    def __init__(self):
        self.master = Master()
        self.jwt = None
        self.feed = None
        self.login_at = 0
        self.calls = []        # REST call times, for the per-minute budget
        self.budget = 90       # REST calls per minute (live prices come from the WebSocket stream)
        self.error = None
        self.lock = threading.Lock()
        self.rl = threading.Lock()
        self.last_call = 0.0
        self.cfg = {}
        self.all = {}          # every NSE stock: name -> quote
        self.indices = {}      # yahoo index symbol -> quote
        self.all_at = None
        self.oi_base = {}      # (date, underlying) -> first OI seen today, for OI change
        self.prev_oi = {}      # near-month future token -> OI at the previous close (getOIData)
        self._thread = None

    # -- config / login
    def read_cfg(self):
        try:
            with open(CFG, encoding="utf-8") as f:
                self.cfg = json.load(f)
        except FileNotFoundError:
            self.cfg = {}
        except json.JSONDecodeError as e:
            self.cfg = {}
            self.error = "angel_config.json is not valid JSON: %s" % e
        return [k for k in FIELDS if not str(self.cfg.get(k) or "").strip() or "YOUR" in str(self.cfg.get(k))]

    def status(self):
        missing = self.read_cfg()
        st = getattr(self, "stream", None)
        return {"stream": st.status if st else None, "stream_ticks": st.ticks if st else 0, "stream_error": st.error if st else None,
                "rest_calls_last_min": len([t for t in self.calls if time.time() - t < 60]),"configured": not missing, "missing": missing, "connected": bool(self.jwt),
                "error": self.error, "client": (self.cfg.get("client_code") or "")[:2] + "***" if not missing else None,
                "all_stocks": len(self.all), "all_at": self.all_at, "master": self.master.ready,
                "fno_underlyings": len(self.master.fno) if self.master.ready else 0}

    def headers(self, auth=True):
        h = {"Content-Type": "application/json", "Accept": "application/json", "X-UserType": "USER",
             "X-SourceID": "WEB", "X-ClientLocalIP": _local_ip(), "X-ClientPublicIP": _local_ip(),
             "X-MACAddress": _mac(), "X-PrivateKey": self.cfg.get("api_key", "")}
        if auth and self.jwt:
            h["Authorization"] = "Bearer " + self.jwt
        return h

    def _http(self, path, body, auth=True):
        with self.rl:  # stay well under SmartAPI rate limits
            now = time.time()
            self.calls = [t for t in self.calls if now - t < 60]
            if auth and len(self.calls) >= int(self.cfg.get("max_calls_per_min") or self.budget):
                raise AngelError("REST budget reached (%d calls/min); using the stream / cached data" % len(self.calls))
            self.calls.append(now)
            wait = 0.34 - (time.time() - self.last_call)
            if wait > 0:
                time.sleep(wait)
            self.last_call = time.time()
        req = urllib.request.Request(BASE + path, data=json.dumps(body).encode(), headers=self.headers(auth), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                txt = r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            txt = e.read().decode("utf-8", "replace")
            if "rate" in txt.lower():  # "Access denied because of exceeding access rate": back off and let call() retry
                time.sleep(1.0)
                return {"status": False, "message": "exceeding access rate"}
            if not txt.strip().startswith("{"):
                raise AngelError("SmartAPI HTTP %d: %s" % (e.code, txt[:200]))
        try:
            return json.loads(txt)
        except json.JSONDecodeError:
            raise AngelError("SmartAPI answered non-JSON: %s" % txt[:200])

    def login(self):
        missing = self.read_cfg()
        if missing:
            raise AngelError("angel_config.json is missing: " + ", ".join(missing))
        d = self._http("/rest/auth/angelbroking/user/v1/loginByPassword",
                       {"clientcode": self.cfg["client_code"].strip(), "password": str(self.cfg["mpin"]).strip(),
                        "totp": totp(self.cfg["totp_secret"])}, auth=False)
        if not d.get("status") or not (d.get("data") or {}).get("jwtToken"):
            self.jwt = None
            self.error = "login failed: %s %s" % (d.get("errorcode") or "", d.get("message") or d)
            raise AngelError(self.error)
        tok = d["data"]["jwtToken"]
        self.jwt = tok[7:] if tok.startswith("Bearer ") else tok
        self.feed = d["data"].get("feedToken")
        self.login_at = time.time()
        self.error = None
        return True

    def ensure(self):
        with self.lock:
            if not self.jwt or time.time() - self.login_at > 6 * 3600:
                self.login()

    def call(self, path, body):
        self.ensure()
        for attempt in range(3):
            d = self._http(path, body)
            if d.get("status") and d.get("data") is not None:
                return d["data"]
            code, msg = d.get("errorcode") or "", (d.get("message") or "")
            if code in ("AG8001", "AG8002", "AG8003", "AB8050", "AB8051") or "token" in msg.lower() and "invalid" in msg.lower():
                with self.lock:
                    self.login()
                continue
            if "rate" in msg.lower() or code in ("AB1004", "AB1019"):
                time.sleep(1.2 * (attempt + 1))
                continue
            raise AngelError("%s %s" % (code, msg or d))
        raise AngelError("SmartAPI kept refusing %s" % path)

    # -- data
    def quote(self, exch_tokens, mode="FULL"):
        """{"NSE": [tokens], "NFO": [...]} -> list of fetched quotes (50 tokens a call)."""
        out = []
        for ex, toks in exch_tokens.items():
            toks = list(dict.fromkeys(toks))
            for i in range(0, len(toks), 50):
                d = self.call("/rest/secure/angelbroking/market/v1/quote/", {"mode": mode, "exchangeTokens": {ex: toks[i:i + 50]}})
                out.extend(d.get("fetched") or [])
        return out

    def candles(self, exchange, token, interval, frm, to):
        d = self.call("/rest/secure/angelbroking/historical/v1/getCandleData",
                      {"exchange": exchange, "symboltoken": token, "interval": interval,
                       "fromdate": frm.strftime("%Y-%m-%d %H:%M"), "todate": to.strftime("%Y-%m-%d %H:%M")})
        return d or []

    def greeks(self, name, expiry):
        try:
            return self.call("/rest/secure/angelbroking/marketData/v1/optionGreek", {"name": name, "expirydate": expiry}) or []
        except AngelError:
            return []  # Greeks are optional; the chain still works without them

    # -- background: every NSE stock + the indices
    def refresh_all(self):
        self.master.load()
        q = self.quote({"NSE": list(self.master.eq.values())}, mode="FULL")
        snap = {}
        for r in q:
            name = self.master.eq_by_token.get(str(r.get("symbolToken")))
            if not name or not r.get("ltp"):
                continue
            close = r.get("close") or 0
            snap[name] = {"name": name, "last": r["ltp"], "pct": round(r.get("percentChange") or ((r["ltp"] / close - 1) * 100 if close else 0), 2),
                          "vol": r.get("tradeVolume") or 0, "open": r.get("open"), "high": r.get("high"), "low": r.get("low"),
                          "prev": close, "h52": r.get("52WeekHigh"), "l52": r.get("52WeekLow"),
                          "uc": r.get("upperCircuit"), "lc": r.get("lowerCircuit")}
        iq = self.quote({"NSE": list(INDEX_TOKENS.values())}, mode="FULL")
        byt = {v: k for k, v in INDEX_TOKENS.items()}
        idx = {}
        for r in iq:
            k = byt.get(str(r.get("symbolToken")))
            if k:
                idx[k] = {"last": r.get("ltp"), "pct": round(r.get("percentChange") or 0, 2), "prev": r.get("close")}
        self.all, self.indices = snap, idx
        self.all_at = now_ist().strftime("%a %b %d %H:%M:%S IST")

    def start(self, is_open):
        """Keep the all-stocks snapshot fresh: every 30 s while NSE is open, every 30 min otherwise."""
        if self._thread:
            return

        def loop():
            while True:
                try:
                    ok = True
                    if not self.read_cfg():
                        self.refresh_all()
                        self.error = None
                except Exception as e:  # noqa
                    self.error, ok = str(e), False
                time.sleep((300 if ok else 90) if is_open() else 1800)
        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()

    def kick(self):
        threading.Thread(target=self._safe_refresh, daemon=True).start()

    def _safe_refresh(self):
        try:
            self.refresh_all()
        except Exception as e:  # noqa
            self.error = str(e)

    # -- per-second prices for the dashboard
    def ticks(self, names, extra):
        """names: NSE stock names / yahoo index symbols; extra: any NSE stock or NFO symbol. -> {key: [ltp, pct]}"""
        self.master.load()
        nse, nfo, back = [], [], {}
        for n in list(names) + list(extra):
            if n.startswith("^"):
                t = INDEX_TOKENS.get(n)
                if t:
                    nse.append(t); back[("NSE", t)] = n
            elif n in self.master.nfo_sym:
                t = self.master.nfo_sym[n]; nfo.append(t); back[("NFO", t)] = n
            elif n in self.master.eq:
                t = self.master.eq[n]; nse.append(t); back[("NSE", t)] = n
        req = {}
        if nse:
            req["NSE"] = nse
        if nfo:
            req["NFO"] = nfo
        out = {}
        for r in self.quote(req, mode="FULL") if req else []:
            k = back.get((r.get("exchange"), str(r.get("symbolToken"))))
            if k and r.get("ltp"):
                close = r.get("close") or 0
                pct = r.get("percentChange")
                if pct is None and close:
                    pct = (r["ltp"] / close - 1) * 100
                out[k] = [r["ltp"], round(pct or 0, 2)]
        return out

    def depth(self, sym):
        """Best 5 bids/asks + LTP + volume of one NFO contract (for the Bookmap)."""
        self.master.load()
        t = self.master.nfo_sym.get(sym)
        if not t:
            raise AngelError("unknown contract " + sym)
        q = self.quote({"NFO": [t]}, mode="FULL")
        if not q:
            raise AngelError("no quote for " + sym)
        r = q[0]
        d = r.get("depth") or {}
        return {"sym": sym, "ltp": r.get("ltp"), "vol": r.get("tradeVolume") or 0, "oi": r.get("opnInterest"),
                "buy": [[x.get("price"), x.get("quantity"), x.get("orders")] for x in d.get("buy") or [] if x.get("price")],
                "sell": [[x.get("price"), x.get("quantity"), x.get("orders")] for x in d.get("sell") or [] if x.get("price")],
                "tbq": r.get("totBuyQuan"), "tsq": r.get("totSellQuan"), "t": time.time()}

    # -- previous-day open interest (the stream's OI field is not OI change vs yesterday)
    def load_prev_oi(self, stop=lambda: False):
        """Fill self.prev_oi {token: OI at yesterday's close} for every near-month future, once a day.
        Uses getOIData (ONE_DAY), paced by the REST budget, saved to cache/prev_oi_<date>.json."""
        self.master.load()
        day = now_ist().date().isoformat()
        path = os.path.join(CACHE, "prev_oi_%s.json" % day)
        if getattr(self, "prev_oi_day", None) != day:
            self.prev_oi, self.prev_oi_day = {}, day
            try:
                with open(path, encoding="utf-8") as f:
                    self.prev_oi = json.load(f)
            except (FileNotFoundError, json.JSONDecodeError):
                pass
        todo = [u["futs"][0][1] for u in self.master.fno.values() if u["futs"] and u["futs"][0][1] not in self.prev_oi]
        frm = (now_ist() - datetime.timedelta(days=10)).strftime("%Y-%m-%d 09:15")
        to = now_ist().strftime("%Y-%m-%d %H:%M")
        for i, t in enumerate(todo):
            if stop():
                break
            while len([x for x in self.calls if time.time() - x < 60]) >= int(self.cfg.get("max_calls_per_min") or self.budget) - 15:
                time.sleep(2)  # leave room for other REST calls
            try:
                rows = self.call("/rest/secure/angelbroking/historical/v1/getOIData",
                                 {"exchange": "NFO", "symboltoken": t, "interval": "ONE_DAY", "fromdate": frm, "todate": to}) or []
            except AngelError:
                continue
            prev = [r for r in rows if str(r.get("time", ""))[:10] < day and r.get("oi")]
            self.prev_oi[t] = prev[-1]["oi"] if prev else 0
            if i % 20 == 19 or i == len(todo) - 1:
                os.makedirs(CACHE, exist_ok=True)
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(self.prev_oi, f)

    def estimate_charges(self, sym, side, qty, price, product):
        """Angel One's own charges for one order (estimateCharges). -> {total, rows:[[name, amount]]}"""
        self.master.load()
        if sym in self.master.nfo_sym:
            exch, tok = "NFO", self.master.nfo_sym[sym]
        else:
            exch, tok = "NSE", self.master.eq.get(sym)
        if not tok:
            raise AngelError("unknown symbol " + sym)
        d = self.call("/rest/secure/angelbroking/brokerage/v1/estimateCharges",
                      {"orders": [{"product_type": product, "transaction_type": side, "quantity": str(int(qty)),
                                   "price": "%.2f" % price, "exchange": exch, "symbol_name": sym, "token": tok}]})
        c = (d.get("charges") or [d.get("summary")])[0]
        rows = []

        def walk(items):
            for it in items or []:
                if it.get("breakup"):
                    walk(it["breakup"])
                elif it.get("amount"):
                    rows.append([it["name"].replace("Angel One ", "").replace("Security Transaction Tax", "STT"), round(float(it["amount"]), 4)])
        walk(c.get("breakup"))
        return {"total": round(float(c["total_charges"]), 4), "rows": rows, "trade_value": c.get("trade_value")}

    # -- F&O
    def underlyings(self):
        self.master.load()
        out = []
        for name, u in self.master.fno.items():
            if not u["futs"] and not u["opts"]:
                continue
            out.append({"name": name, "index": u["index"], "lot": u["lot"], "expiries": sorted(u["opts"])[:8]})
        out.sort(key=lambda x: (not x["index"], x["name"]))
        return out

    def spot_token(self, name):
        return UNDERLYING_INDEX.get(name) or self.master.eq.get(name)

    def futures_board(self):
        """Near-month future of every F&O underlying."""
        self.master.load()
        near = {}
        for name, u in self.master.fno.items():
            if u["futs"]:
                near[u["futs"][0][1]] = (name, u["futs"][0][0], u["lot"])
        q = self.quote({"NFO": list(near)}, mode="FULL")
        out = []
        for r in q:
            n = near.get(str(r.get("symbolToken")))
            if not n or not r.get("ltp"):
                continue
            oi = r.get("opnInterest") or 0
            base = self.oi_base.setdefault((now_ist().date().isoformat(), n[0]), oi)
            out.append({"name": n[0], "expiry": n[1], "lot": n[2], "last": r["ltp"], "pct": round(r.get("percentChange") or 0, 2),
                        "oi": oi, "oi_chg": round((oi / base - 1) * 100, 2) if base else 0, "vol": r.get("tradeVolume") or 0,
                        "open": r.get("open"), "high": r.get("high"), "low": r.get("low"), "close": r.get("close")})
        return out

    def chain(self, name, expiry=None, width=15):
        self.master.load()
        u = self.master.fno.get(name)
        if not u or not u["opts"]:
            raise AngelError("%s has no options listed" % name)
        exps = sorted(u["opts"])
        expiry = expiry if expiry in u["opts"] else exps[0]
        rows = u["opts"][expiry]
        st = self.spot_token(name)
        fut = u["futs"][0] if u["futs"] else None
        req = {"NSE": [st]} if st else {}
        q0 = self.quote(dict(req, **({"NFO": [fut[1]]} if fut else {})), mode="FULL") if (st or fut) else []
        spot = next((r for r in q0 if str(r.get("symbolToken")) == st and r.get("exchange") == "NSE"), None)
        futq = next((r for r in q0 if fut and str(r.get("symbolToken")) == fut[1]), None)
        ref = (spot or futq or {}).get("ltp")
        strikes = sorted({r[0] for r in rows})
        if not ref:
            ref = strikes[len(strikes) // 2]
        atm = min(strikes, key=lambda s: abs(s - ref))
        i = strikes.index(atm)
        keep = set(strikes[max(0, i - width): i + width + 1])
        toks = {r[2]: r for r in rows if r[0] in keep}
        q = self.quote({"NFO": list(toks)}, mode="FULL")
        g = self.greeks(name, rows[0][4])
        gmap = {}
        for x in g:
            try:
                gmap[(float(x["strikePrice"]), x["optionType"])] = x
            except (KeyError, ValueError, TypeError):
                pass
        chain = {}
        for r in q:
            meta = toks.get(str(r.get("symbolToken")))
            if not meta:
                continue
            k, typ = meta[0], meta[1]
            gx = gmap.get((k, typ), {})
            chain.setdefault(k, {"strike": k})[typ] = {
                "token": meta[2], "symbol": meta[3], "ltp": r.get("ltp"), "chg": r.get("netChange"), "pct": r.get("percentChange"),
                "oi": r.get("opnInterest") or 0, "vol": r.get("tradeVolume") or 0,
                "iv": _f(gx.get("impliedVolatility")), "delta": _f(gx.get("delta")), "theta": _f(gx.get("theta")),
                "gamma": _f(gx.get("gamma")), "vega": _f(gx.get("vega"))}
        lines = [chain[k] for k in sorted(chain)]
        ce_oi = sum((x.get("CE") or {}).get("oi", 0) for x in lines)
        pe_oi = sum((x.get("PE") or {}).get("oi", 0) for x in lines)
        pain = None
        if lines:
            def loss(s):
                return sum((x.get("CE") or {}).get("oi", 0) * max(0, s - x["strike"]) +
                           (x.get("PE") or {}).get("oi", 0) * max(0, x["strike"] - s) for x in lines)
            pain = min((x["strike"] for x in lines), key=loss)
        atm_line = chain.get(atm, {})
        ivs = [v for v in ((atm_line.get("CE") or {}).get("iv"), (atm_line.get("PE") or {}).get("iv")) if v]
        return {"name": name, "expiry": expiry, "expiries": exps[:10], "lot": u["lot"], "index": u["index"],
                "spot": (spot or {}).get("ltp"), "spot_pct": (spot or {}).get("percentChange"),
                "fut": futq and {"ltp": futq.get("ltp"), "pct": futq.get("percentChange"), "oi": futq.get("opnInterest"), "expiry": fut[0]},
                "atm": atm, "pcr": round(pe_oi / ce_oi, 2) if ce_oi else None, "max_pain": pain,
                "atm_iv": round(sum(ivs) / len(ivs), 2) if ivs else None, "ce_oi": ce_oi, "pe_oi": pe_oi,
                "vix": (self.indices.get("INDIAVIX") or {}).get("last"), "rows": lines, "greeks": bool(gmap),
                "at": now_ist().strftime("%H:%M:%S IST")}


def _f(x):
    try:
        return round(float(x), 4)
    except (TypeError, ValueError):
        return None
