"""Day Trader Terminal: a local server that feeds the dashboard with REAL market data.

Data: Yahoo Finance (spark + chart JSON, headline RSS). Free, unofficial, may lag.
Logic: imports the day-trader-skill plugin's own modules (scanner find_setups,
news parse_rss, timemachine time_machine) so the numbers match the skills.
Nothing here places an order anywhere.

Run:  python server.py      then open http://127.0.0.1:8765
"""
import concurrent.futures as cf
import datetime
import glob
import importlib.util
import json
import math
import os
import random
import re
import statistics
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
PORT = 8765
ON_VERCEL = bool(os.environ.get("VERCEL"))
HOSTED_MSG = ("Angel One (live F&O) works only in the local version: it needs your own SmartAPI login and your "
              "registered static IP, which a public website cannot use safely. Run START.bat on your PC.")
UA = "Mozilla/5.0 (compatible; day-trader-terminal/1.0)"


# ------------------------------------------------------------ plugin modules
def plugin_root():
    vendored = os.path.join(HERE, "vendor", "day-trader-skill")  # MIT, copied from the plugin (see its LICENSE)
    if os.path.isdir(vendored):
        return vendored
    base = os.path.expanduser("~/.claude/plugins/cache/day-trader-skill/day-trader-skill")
    vers = sorted(glob.glob(os.path.join(base, "*")))
    if not vers:
        sys.exit("day-trader-skill plugin not found under " + base)
    return vers[-1]


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


ROOT = plugin_root()
scan = load("dt_scan", "trader-scanner/scan.py")
news = load("dt_news", "trader-news/news.py")
sys.path.insert(0, HERE)
import angel  # noqa: E402
import stream  # noqa: E402
ANGEL = angel.Angel()


def _stream_creds():
    if ON_VERCEL or ANGEL.read_cfg():
        return None
    try:
        ANGEL.ensure()
    except Exception:  # noqa
        return None
    if not (ANGEL.jwt and ANGEL.feed):
        return None
    return {"jwt": "Bearer " + ANGEL.jwt, "api_key": ANGEL.cfg["api_key"], "client_code": ANGEL.cfg["client_code"],
            "feed_token": ANGEL.feed}


STREAM = stream.Stream(_stream_creds)
ANGEL.stream = STREAM
tm = load("dt_tm", "trader-timemachine/timemachine.py")

# ------------------------------------------------------------ universe (real tickers)
SECTORS = {
    "XLK": ("TECH", ["AAPL", "MSFT", "NVDA", "AVGO", "ORCL", "CRM", "ADBE", "AMD", "CSCO", "INTC", "QCOM", "TXN", "MU", "NOW", "IBM"]),
    "XLC": ("COMM SVCS", ["GOOGL", "META", "NFLX", "DIS", "TMUS", "VZ", "T", "CMCSA"]),
    "XLY": ("CONS DISC", ["AMZN", "TSLA", "HD", "MCD", "NKE", "SBUX", "LOW", "BKNG", "TJX"]),
    "XLF": ("FINANCIALS", ["JPM", "BAC", "WFC", "GS", "MS", "V", "MA", "C", "AXP", "BLK", "SCHW"]),
    "XLV": ("HEALTH", ["LLY", "UNH", "JNJ", "ABBV", "MRK", "PFE", "TMO", "ABT", "AMGN", "ISRG"]),
    "XLE": ("ENERGY", ["XOM", "CVX", "COP", "SLB", "EOG", "OXY", "PSX"]),
    "XLI": ("INDUSTRIALS", ["CAT", "GE", "BA", "HON", "UPS", "RTX", "LMT", "DE", "UNP"]),
    "XLP": ("STAPLES", ["PG", "KO", "PEP", "WMT", "COST", "PM", "MDLZ"]),
    "XLB": ("MATERIALS", ["LIN", "FCX", "NEM", "SHW", "APD", "NUE"]),
    "XLU": ("UTILITIES", ["NEE", "DUK", "SO", "D", "AEP"]),
    "XLRE": ("REAL ESTATE", ["PLD", "AMT", "EQIX", "SPG", "O"]),
}
EXTRA = ["SPY", "QQQ", "IWM", "PLTR", "COIN", "SMCI", "SHOP", "UBER", "MSTR", "ARM"]
STOCKS = [s for _, (_, l) in SECTORS.items() for s in l]
ALL = list(SECTORS) + STOCKS + EXTRA



# ------------------------------------------------------------ India (NSE) universe
SECTORS_IN = {
    "^CNXIT": ("IT", ["TCS.NS", "INFY.NS", "HCLTECH.NS", "WIPRO.NS", "TECHM.NS", "PERSISTENT.NS", "COFORGE.NS", "MPHASIS.NS"]),
    "^NSEBANK": ("BANK", ["HDFCBANK.NS", "ICICIBANK.NS", "SBIN.NS", "KOTAKBANK.NS", "AXISBANK.NS", "INDUSINDBK.NS", "FEDERALBNK.NS", "BANKBARODA.NS"]),
    "^CNXPSUBANK": ("PSU BANK", ["PNB.NS", "CANBK.NS", "UNIONBANK.NS", "INDIANB.NS", "BANKINDIA.NS"]),
    "^CNXFIN": ("FIN SERVICES", ["BAJFINANCE.NS", "BAJAJFINSV.NS", "SHRIRAMFIN.NS", "CHOLAFIN.NS", "HDFCLIFE.NS", "SBILIFE.NS", "MUTHOOTFIN.NS", "PFC.NS", "RECLTD.NS"]),
    "^CNXPHARMA": ("PHARMA", ["SUNPHARMA.NS", "CIPLA.NS", "DRREDDY.NS", "DIVISLAB.NS", "LUPIN.NS", "AUROPHARMA.NS", "TORNTPHARM.NS", "ZYDUSLIFE.NS"]),
    "^CNXAUTO": ("AUTO", ["MARUTI.NS", "M%26M.NS", "BAJAJ-AUTO.NS", "EICHERMOT.NS", "HEROMOTOCO.NS", "TVSMOTOR.NS", "ASHOKLEY.NS"]),
    "^CNXFMCG": ("CONSUMER", ["HINDUNILVR.NS", "ITC.NS", "NESTLEIND.NS", "BRITANNIA.NS", "TATACONSUM.NS", "DABUR.NS", "GODREJCP.NS", "VBL.NS"]),
    "^CNXMETAL": ("METALS", ["TATASTEEL.NS", "JSWSTEEL.NS", "HINDALCO.NS", "VEDL.NS", "JINDALSTEL.NS", "NMDC.NS", "SAIL.NS", "COALINDIA.NS"]),
    "^CNXENERGY": ("ENERGY", ["RELIANCE.NS", "ONGC.NS", "NTPC.NS", "POWERGRID.NS", "BPCL.NS", "IOC.NS", "TATAPOWER.NS", "ADANIGREEN.NS"]),
    "^CNXREALTY": ("REALTY", ["DLF.NS", "GODREJPROP.NS", "LODHA.NS", "OBEROIRLTY.NS", "PRESTIGE.NS", "PHOENIXLTD.NS"]),
    "^CNXINFRA": ("INFRA", ["LT.NS", "ADANIPORTS.NS", "ULTRACEMCO.NS", "GRASIM.NS", "SIEMENS.NS", "BHARTIARTL.NS"]),
}
EXTRA_IN = ["^NSEI", "ADANIENT.NS", "TITAN.NS", "ASIANPAINT.NS", "TRENT.NS", "HAL.NS", "BEL.NS", "IRCTC.NS", "ETERNAL.NS", "JIOFIN.NS"]
for _m in list(SECTORS_IN.values()):
    _m[1][:] = [x.replace("%26", "&") for x in _m[1]]
IST = datetime.timedelta(hours=5, minutes=30)
NSE_OPEN, NSE_BARS, SIM_BARS = 9 * 60 + 15, 75, 72

MK = {
    "us": {"sectors": SECTORS, "extra": EXTRA, "cur": "$", "tz": "America/New_York", "nbars": 78,
           "axis": [[0, "09:30"], [18, "11:00"], [36, "12:30"], [54, "14:00"], [72, "15:30"]], "first": "09:30", "last": "16:00",
           "index": "SPY", "budget": 5000, "maxloss": 50},
    "in": {"sectors": SECTORS_IN, "extra": EXTRA_IN, "cur": "₹", "tz": "Asia/Kolkata", "nbars": NSE_BARS,
           "axis": [[0, "09:15"], [18, "10:45"], [36, "12:15"], [54, "13:45"], [72, "15:15"]], "first": "09:15", "last": "15:30",
           "index": "^NSEI", "budget": 100000, "maxloss": 1000},
}
for _k, _v in MK.items():
    _v["stocks"] = [s for _, (_, l) in _v["sectors"].items() for s in l]
    _v["all"] = list(_v["sectors"]) + _v["stocks"] + _v["extra"]


def ist(ts):
    return datetime.datetime.utcfromtimestamp(ts) + IST


def disp(sym):
    return sym.replace(".NS", "").replace("^NSEI", "NIFTY 50")


# ------------------------------------------------------------ http + cache
_cache, _lock = {}, threading.Lock()


def cached(key, ttl, fn):
    with _lock:
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _lock:
        _cache[key] = (time.time(), val)
    return val


def get(url, timeout=20):
    last = None
    for host in ("query2", "query1"):
        u = url.replace("{h}", host)
        try:
            req = urllib.request.Request(u, headers={"User-Agent": UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except Exception as e:  # noqa
            last = e
            if "{h}" not in url:
                break
    raise RuntimeError("Yahoo did not answer: %s" % last)


def spark(symbols, rng, interval, m="us"):
    batches = [symbols[i:i + 20] for i in range(0, len(symbols), 20)]

    def one(b):
        if m == "us":
            txt = get("https://{h}.finance.yahoo.com" + scan.spark_path(b, rng, interval))
            return scan.parse_spark(txt)
        txt = get("https://{h}.finance.yahoo.com/v7/finance/spark?symbols=%s&range=%s&interval=%s"
                  % (urllib.parse.quote(",".join(b), safe=","), rng, interval))
        doc = json.loads(txt)
        out = {}
        for item in (doc.get("spark") or {}).get("result") or []:
            resp = item.get("response") or []
            if resp:
                out[item["symbol"]] = scan.series_from_result(resp[0])
        return out
    out = {}
    with cf.ThreadPoolExecutor(3) as ex:
        for part in ex.map(one, batches):
            out.update(part)
    return out


def market_status(m="us", as_of=0):
    now = datetime.datetime.utcnow()
    if m == "us":
        et = scan.to_eastern(now)
        s = scan.session(et.date())
        if s and s[0] <= et.time() < s[1]:
            return {"open": True, "label": "NYSE OPEN", "et": et.strftime("%a %H:%M ET")}
        return {"open": False, "label": "NYSE CLOSED", "et": et.strftime("%a %H:%M ET")}
    t = now + IST
    mins = t.hour * 60 + t.minute
    fresh = as_of and (time.time() - as_of) < 30 * 60  # guards NSE holidays
    ok = t.weekday() < 5 and NSE_OPEN <= mins < NSE_OPEN + 375 and fresh
    return {"open": bool(ok), "label": "NSE OPEN" if ok else "NSE CLOSED", "et": t.strftime("%a %H:%M IST")}


def ts_label(m, ts):
    return scan.ts_to_eastern(ts) if m == "us" else ist(ts)


# ------------------------------------------------------------ endpoints
def build_market(m="us"):
    cfg = MK[m]
    intra = spark(cfg["all"], "1d", "5m", m)
    rows = {}
    as_of = 0
    for sym, s in intra.items():
        mt = s["meta"]
        prev = mt.get("chartPreviousClose") or mt.get("previousClose")
        last = mt.get("regularMarketPrice")
        if not prev or last is None:
            continue
        as_of = max(as_of, mt.get("regularMarketTime") or 0)
        rmt = mt.get("regularMarketTime") or 0
        # Yahoo pads the rest of an open session with copies of the last price: keep bars that have started
        path = [round((c / prev - 1) * 100, 3) if c and (not rmt or t <= rmt) else None for t, c in zip(s["t"], s["c"])]
        while path and path[-1] is None:
            path.pop()
        rows[sym] = {"sym": sym, "name": disp(sym), "last": round(last, 2), "prev": round(prev, 2),
                     "pct": round((last / prev - 1) * 100, 2), "path": path}
    live = m == "in" and bool(ANGEL.all)
    if live:  # Angel One live prices replace Yahoo's delayed ones; Yahoo still draws the intraday paths
        for sym, r in rows.items():
            a = ANGEL.indices.get(sym) if sym.startswith("^") else ANGEL.all.get(disp(sym))
            if a and a.get("last"):
                r["last"], r["pct"] = round(a["last"], 2), a["pct"]
    setups = cached("setups:" + m, 600, lambda: build_setups(m))
    sectors = []
    for etf, (name, members) in cfg["sectors"].items():
        if etf not in rows:
            continue
        ms = [rows[x] for x in members if x in rows]
        sectors.append({"etf": etf, "name": name, "pct": rows[etf]["pct"],
                        "up": sum(1 for r in ms if r["pct"] > 0), "n": len(ms), "members": [r["sym"] for r in ms]})
    pool = [x for x in cfg["stocks"] + cfg["extra"] if x in rows and not x.startswith("^")]
    stocks = [rows[x] for x in pool]
    for r in stocks:
        r["setups"] = setups.get(r["sym"], [])
    lt = ts_label(m, as_of).strftime("%a %b %d %H:%M ") + ("ET" if m == "us" else "IST") if as_of else None
    idx = rows.get(cfg["index"])
    return {"market": m, "status": market_status(m, as_of), "cur": cfg["cur"], "tz": cfg["tz"], "nbars": cfg["nbars"],
            "axis": cfg["axis"], "first": cfg["first"], "last": cfg["last"], "defaults": {"budget": cfg["budget"], "maxloss": cfg["maxloss"]},
            "index": {"name": disp(cfg["index"]), "last": idx["last"], "pct": idx["pct"]} if idx else None,
            "as_of_et": lt, "sectors": sectors, "stocks": stocks,
            "bull": sum(1 for r in stocks if r["pct"] > 0), "bear": sum(1 for r in stocks if r["pct"] < 0),
            "all": [[a["name"], a["pct"], a["last"]] for a in ANGEL.all.values()] if live else None,
            "all_bull": sum(1 for a in ANGEL.all.values() if a["pct"] > 0) if live else None,
            "all_bear": sum(1 for a in ANGEL.all.values() if a["pct"] < 0) if live else None,
            "live": live, "live_at": ANGEL.all_at if live else None,
            "source": "Angel One SmartAPI (live) + Yahoo paths" if live else "Yahoo Finance (free, may be delayed)"}


def build_setups(m="us"):
    """The scanner skill's daily setups (find_setups) on 3 months of real daily closes."""
    cfg = MK[m]
    daily = spark(cfg["stocks"] + cfg["extra"], "3mo", "1d", m)
    now = datetime.datetime.utcnow()
    out = {}
    for sym, s in daily.items():
        if m == "us":
            closes = [c for _, c in scan.daily_closes(s, now)]
        else:
            today = (now + IST).date()
            by = {}
            for ts, c in zip(s["t"], s["c"]):
                if c is None:
                    continue
                d = ist(ts).date()
                by[d] = float(c)
            if by and max(by) == today and market_status("in", time.time())["open"]:
                by.pop(today)  # the day is not finished: do not scan a half-formed bar
            closes = [by[d] for d in sorted(by)]
        if len(closes) >= 30:
            tags, _ = scan.find_setups(closes)
            out[sym] = tags
    return out


def build_news(symbols):
    def one(sym):
        try:
            txt = get(news.YAHOO % urllib.parse.quote(sym))
            return news.parse_rss(txt.encode("utf-8"), disp(sym))
        except Exception:
            return []
    items = []
    with cf.ThreadPoolExecutor(4) as ex:
        for part in ex.map(one, symbols):
            items.extend(part)
    out, seen = [], set()
    for it in items:
        key = (it.get("link") or "", (it.get("title") or "").lower().strip())
        if key[0] in seen or key[1] in seen:
            continue
        seen.update(k for k in key if k)
        t = it.get("time")
        out.append({"ticker": it["ticker"], "title": it["title"], "link": it["link"],
                    "time": t.isoformat() if hasattr(t, "isoformat") else t})
    out.sort(key=lambda x: x["time"] or "", reverse=True)
    return out[:40]


def build_clocks():
    sp = spark(["^NSEI", "^GSPC"], "1d", "5m", "in")
    out = {}
    for key, sym, name in (("in", "^NSEI", "NIFTY 50"), ("us", "^GSPC", "S&P 500")):
        s = sp.get(sym)
        mt = s["meta"] if s else {}
        last, prev = mt.get("regularMarketPrice"), mt.get("chartPreviousClose") or mt.get("previousClose")
        if key == "in" and ANGEL.indices.get("^NSEI"):
            a = ANGEL.indices["^NSEI"]
            last, prev = a["last"], a["prev"] or prev
        out[key] = {"index": name, "last": last, "pct": round((last / prev - 1) * 100, 2) if last and prev else None,
                    "status": market_status(key, mt.get("regularMarketTime") or 0)}
    return out


def build_ticks(m, extra):
    """Latest price of every stock on the dashboard (+ the two headline indices + open positions)."""
    cfg = MK[m]
    names = [x for x in cfg["all"] if x not in ("^NSEI", "^GSPC")] + ["^NSEI", "^GSPC"]
    out, src = {}, "yahoo"
    if m == "in" and angel_live():
        ANGEL.master.load()
        want = []
        for x in [x for x in names if x != "^GSPC"] + list(extra):
            key = x if x.startswith("^") else disp(x)
            if x.startswith("^"):
                t, ex = angel.INDEX_TOKENS.get(x), "NSE"
            elif key in ANGEL.master.nfo_sym:
                t, ex = ANGEL.master.nfo_sym[key], "NFO"
            else:
                t, ex = ANGEL.master.eq.get(key), "NSE"
            if t:
                want.append((key, ex, t))
        STREAM.subscribe([(ex, t) for _, ex, t in want], stream.QUOTE)
        for key, ex, t in want:
            d = STREAM.get(ex, t)
            if d and d.get("ltp"):
                out[key] = [d["ltp"], spct(d) or 0]
        if out:
            src = "angel"
    ysyms = [x for x in names if (disp(x) if not x.startswith("^") else x) not in out]
    xmap = {}
    for e in extra:
        if e in out:
            continue
        if re.search(r"\d{2}[A-Z]{3}\d{2}.*(CE|PE|FUT)$", e):
            continue  # NSE options/futures: Angel One only
        y = e if ("." in e or e.startswith("^") or m == "us") else e + ".NS"
        xmap[y] = e
    want = list(dict.fromkeys(ysyms + list(xmap)))
    if want:
        for sym, s_ in spark(want, "1d", "1d", m).items():
            mt = s_["meta"]
            last, prev = mt.get("regularMarketPrice"), mt.get("chartPreviousClose") or mt.get("previousClose")
            if last is None:
                continue
            v = [round(last, 2), round((last / prev - 1) * 100, 2) if prev else 0]
            key = sym if sym.startswith("^") else disp(sym)
            out.setdefault(key, v)
            if sym in xmap:
                out[xmap[sym]] = v
    return {"t": time.time(), "src": src, "p": out}


# ------------------------------------------------------------ F&O paper trading
# Prices: Angel One live quotes when connected (local), otherwise a Black-Scholes MODEL price
# recomputed every second from the live underlying (Yahoo) and India VIX / the stock's own 30-day volatility.
YSPOT = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "FINNIFTY": "^CNXFIN", "MIDCPNIFTY": "NIFTY_MID_SELECT.NS", "NIFTYNXT50": "^NSMIDCP"}
RATE = 0.065


def yspot(name):
    return YSPOT.get(name) or name + ".NS"


def ncdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def years_to(exp_iso):
    d = datetime.date.fromisoformat(exp_iso)
    close_utc = datetime.datetime(d.year, d.month, d.day, 15, 30) - IST
    return max((close_utc - datetime.datetime.utcnow()).total_seconds(), 60) / (365.0 * 86400)


def bs_price(S, K, T, vol, typ):
    if typ == "FUT":
        return S * math.exp(RATE * T)
    sd = vol * math.sqrt(T)
    d1 = (math.log(S / K) + (RATE + vol * vol / 2) * T) / sd
    d2 = d1 - sd
    if typ == "CE":
        return S * ncdf(d1) - K * math.exp(-RATE * T) * ncdf(d2)
    return K * math.exp(-RATE * T) * ncdf(-d2) - S * ncdf(-d1)


def tick_round(x, step=0.05):
    return round(max(step, round(x / step) * step), 2)


def angel_live():
    """Angel One's WebSocket stream is connected (local version with angel_config.json)."""
    if ON_VERCEL or ANGEL.read_cfg():
        return False
    STREAM.start()
    return STREAM.live()


def sq(ex, token, mode=stream.QUOTE):
    """Latest streamed packet for a token (subscribing on first use)."""
    STREAM.subscribe([(ex, token)], mode)
    return STREAM.get(ex, token)


def spct(d):
    return round((d["ltp"] / d["close"] - 1) * 100, 2) if d and d.get("close") else None


def stock_vol(name):
    def calc():
        d = spark([yspot(name)], "3mo", "1d", "in")
        s_ = next(iter(d.values()), None)
        c = [x for x in (s_ or {}).get("c", []) if x]
        r = [math.log(c[i] / c[i - 1]) for i in range(1, len(c))][-30:]
        if len(r) < 10:
            return 0.30
        m_ = sum(r) / len(r)
        return max(0.12, math.sqrt(sum((x - m_) ** 2 for x in r) / (len(r) - 1)) * math.sqrt(252))
    return cached("vol:" + name, 3600, calc)


def spots(names):
    """{underlying: [last, pct]} + India VIX, from Yahoo (1 s cache)."""
    ys = {yspot(n): n for n in names}
    ys["^INDIAVIX"] = "INDIAVIX"

    def fetch():
        out = {}
        for sym, s_ in spark(list(ys), "1d", "1d", "in").items():
            mt = s_["meta"]
            last, prev = mt.get("regularMarketPrice"), mt.get("chartPreviousClose") or mt.get("previousClose")
            if last:
                out[ys.get(sym, sym)] = [last, round((last / prev - 1) * 100, 2) if prev else 0]
        return out
    return cached("spots:" + ",".join(sorted(ys)), 1, fetch)


def model_ltps(syms):
    meta = ANGEL.master.nfo_meta
    names = sorted({meta[x][0] for x in syms if x in meta})
    sp = spots(names) if names else {}
    vix = (sp.get("INDIAVIX") or [15])[0] / 100.0
    out = {}
    for x in syms:
        mt = meta.get(x)
        if not mt or mt[0] not in sp:
            continue
        name, exp, k, typ, lot, tok = mt
        vol = vix * 1.05 if name in YSPOT else stock_vol(name)
        out[x] = tick_round(bs_price(sp[mt[0]][0], k, years_to(exp), vol, typ))
    return out, sp, vix


def fno_ltps(syms):
    """Latest price for NFO symbols: {sym: ltp}, plus the source."""
    ANGEL.master.load()
    syms = [x for x in syms if x in ANGEL.master.nfo_meta]
    if angel_live() and syms:
        STREAM.subscribe([("NFO", ANGEL.master.nfo_sym[x]) for x in syms], stream.QUOTE)
        out = {}
        for x in syms:
            d = STREAM.get("NFO", ANGEL.master.nfo_sym[x])
            if d and d.get("ltp"):
                out[x] = d["ltp"]
        return out, "angel"   # a contract with no tick yet stays empty: never a model price under a LIVE label
    return model_ltps(syms)[0], "model"


def fno_board(name, expiry, width):
    ANGEL.master.load()
    u = ANGEL.master.fno.get(name)
    if not u or not u["opts"]:
        return {"error": "%s has no options listed" % name}
    exps = sorted(u["opts"])
    expiry = expiry if expiry in u["opts"] else exps[0]
    rows = u["opts"][expiry]
    live = angel_live()
    sp = spots([name])
    spot = (sp.get(name) or [None, None])
    if live:
        t = ANGEL.spot_token(name)
        d = sq("NSE", t) if t else None
        if d and d.get("ltp"):
            spot = [d["ltp"], spct(d) if spct(d) is not None else spot[1]]
    strikes = sorted({r[0] for r in rows})
    ref = spot[0] or strikes[len(strikes) // 2]
    atm = min(strikes, key=lambda k: abs(k - ref))
    i = strikes.index(atm)
    keep = strikes[max(0, i - width): i + width + 1]
    syms = [r[3] for r in rows if r[0] in keep]
    fut = u["futs"][0][2] if u["futs"] else None
    prices, src = fno_ltps(syms + ([fut] if fut else []))
    by = {}
    for r in rows:
        if r[0] in keep:
            by.setdefault(r[0], {"strike": r[0]})[r[1]] = {"sym": r[3], "ltp": prices.get(r[3])}
    vix = (sp.get("INDIAVIX") or [None])[0]
    return {"name": name, "expiry": expiry, "expiries": exps[:10], "lot": u["lot"], "index": u["index"], "src": src,
            "spot": spot[0], "spot_pct": spot[1], "vix": vix,
            "iv": round((vix / 100 * 1.05 if name in YSPOT else stock_vol(name)) * 100, 1) if src == "model" and vix else None,
            "fut": {"sym": fut, "ltp": prices.get(fut), "expiry": u["futs"][0][0]} if fut else None,
            "atm": atm, "rows": [by[k] for k in keep if k in by], "t": time.time(),
            "dte": round(years_to(expiry) * 365, 2)}


_oi_thread = None


def build_scan():
    """Every F&O underlying: price, % move, day range, volume, and (with Angel One) futures OI change."""
    ANGEL.master.load()
    unders = [u for u in ANGEL.underlyings()]
    rows = {u["name"]: {"name": u["name"], "index": u["index"], "lot": u["lot"]} for u in unders}
    src = "yahoo"
    if angel_live():
        near = {}
        for n in rows:
            u = ANGEL.master.fno.get(n)
            if u and u["futs"]:
                near[n] = u["futs"][0][1]
        STREAM.subscribe([("NFO", t) for t in near.values()], stream.SNAP)
        got = 0
        for n, t in near.items():
            d = STREAM.get("NFO", t)
            if d and d.get("ltp") and d.get("close"):
                prev = ANGEL.prev_oi.get(t) if hasattr(ANGEL, "prev_oi") else None
                oi = d.get("oi")
                rows[n].update(last=d["ltp"], pct=spct(d), high=d.get("high"), low=d.get("low"), open=d.get("open"),
                               vol=d.get("vol") or 0, oi=oi, oi_chg=round((oi / prev - 1) * 100, 2) if oi and prev else None,
                               turnover=d["ltp"] * (d.get("vol") or 0), fut=True)
                got += 1
        src = "angel" if got > len(near) * 0.6 else "yahoo"
    if src == "yahoo":
        ys = {yspot(n): n for n in rows}
        for sym, s_ in spark(list(ys), "1d", "1d", "in").items():
            mt = s_["meta"]
            n = ys.get(sym)
            last, prev = mt.get("regularMarketPrice"), mt.get("chartPreviousClose") or mt.get("previousClose")
            if n and last and prev:
                vol = mt.get("regularMarketVolume") or 0
                rows[n].update(last=last, pct=round((last / prev - 1) * 100, 2), high=mt.get("regularMarketDayHigh"),
                               low=mt.get("regularMarketDayLow"), vol=vol, turnover=last * vol, oi=None, oi_chg=None)
    out = [r for r in rows.values() if r.get("last")]
    if src == "angel":
        global _oi_thread
        if not _oi_thread or not _oi_thread.is_alive():
            _oi_thread = threading.Thread(target=ANGEL.load_prev_oi, daemon=True)
            _oi_thread.start()
    return {"oi_ready": sum(1 for r in out if r.get("oi_chg") is not None), "src": src, "t": time.time(), "rows": out, "open": market_status("in", time.time())["open"]}


def build_book(m, syms):
    """Executable prices: {sym: {ltp, bid, ask, buy:[[p,q,o]..], sell:[..], src}}.
    Angel One stream (5-level depth) when live; otherwise last price only (the client then models the spread)."""
    out, rest = {}, []
    if m == "in" and angel_live():
        ANGEL.master.load()
        for x in syms:
            if x in ANGEL.master.nfo_sym:
                ex, t = "NFO", ANGEL.master.nfo_sym[x]
            else:
                ex, t = "NSE", ANGEL.master.eq.get(x)
            d = sq(ex, t, stream.SNAP) if t else None
            if d and d.get("ltp") and "buy" in d:
                out[x] = {"ltp": d["ltp"], "bid": d["buy"][0][0] if d["buy"] else None, "ask": d["sell"][0][0] if d["sell"] else None,
                          "buy": d["buy"], "sell": d["sell"], "src": "angel", "age_ms": int((time.time() - d.get("rx", time.time())) * 1000)}
            else:
                rest.append(x)
    else:
        rest = list(syms)
    if rest:
        nfo = [x for x in rest if re.search(r"\d{2}[A-Z]{3}\d{2}.*(CE|PE|FUT)$", x)]
        if nfo:
            p, src = fno_ltps(nfo)
            for x, v in p.items():
                out[x] = {"ltp": v, "bid": None, "ask": None, "src": src}
        eq = [x for x in rest if x not in nfo]
        if eq:
            ys = {(x if ("." in x or m == "us") else x + ".NS"): x for x in eq}
            for sym, s_ in spark(list(ys), "1d", "1d", m).items():
                last = s_["meta"].get("regularMarketPrice")
                if last and sym in ys:
                    out[ys[sym]] = {"ltp": last, "bid": None, "ask": None, "src": "yahoo"}
    return out


def floor_cent(x):
    return math.floor(x * 100 + 1e-9) / 100


def clock12(mins):
    h, mi = divmod(mins, 60)
    return "%d:%02d %s" % (h % 12 or 12, mi, "AM" if h < 12 else "PM")


def build_session(sym, m="us"):
    return build_session_us(sym) if m == "us" else build_session_in(sym)


def pctile(a, q):
    return a[min(len(a) - 1, max(0, int(round(q * (len(a) - 1)))))]


def build_session_in(sym):
    """NSE: the same method as the Time Machine skill (bootstrap past 5-min bars, 10,000 replays),
    on NSE hours: 75 bars from 9:15 IST. The skill's own file is New-York-only, so this is a port."""
    sym = sym.strip().upper()
    if "." not in sym and not sym.startswith("^"):
        sym += ".NS"
    text = get("https://{h}.finance.yahoo.com/v8/finance/chart/%s?range=60d&interval=5m" % urllib.parse.quote(sym))
    doc = json.loads(text)
    res = ((doc.get("chart") or {}).get("result") or [None])[0]
    if not res:
        return {"symbol": disp(sym), "error": "Yahoo has no chart for %s" % sym}
    mt = res.get("meta") or {}
    q = (res["indicators"]["quote"] or [{}])[0]
    now = time.time()
    days = {}
    for i, ts in enumerate(res.get("timestamp") or []):
        o, h, l, c, v = (q[k][i] if i < len(q[k]) else None for k in ("open", "high", "low", "close", "volume"))
        if None in (o, h, l, c) or ts % 300 or ts + 300 > now:
            continue
        loc = datetime.datetime.utcfromtimestamp(ts) + IST
        slot = (loc.hour * 60 + loc.minute - NSE_OPEN) // 5
        if not 0 <= slot < NSE_BARS:
            continue
        days.setdefault(loc.date().isoformat(), {})[slot] = {"o": o, "h": h, "l": l, "c": c, "v": v or 0,
                                                              "t": loc.strftime("%H:%M")}
    if not days:
        return {"symbol": disp(sym), "error": "no 5-minute bars from Yahoo"}
    day = max(days)
    D = days[day]
    st = market_status("in", mt.get("regularMarketTime") or 0)
    if not all(i in D for i in range(3)):
        return {"symbol": disp(sym), "error": "fewer than 3 bars so far today (opening range not formed yet)"}
    oh, ol = max(D[i]["h"] for i in range(3)), min(D[i]["l"] for i in range(3))
    base = {"symbol": disp(sym), "date": day, "or_high": round(oh, 2), "or_low": round(ol, 2), "last": mt.get("regularMarketPrice"),
            "nbars": NSE_BARS, "status": st,
            "bars": [dict(D[i]) for i in sorted(D)]}
    k = next((i for i in sorted(D) if i >= 3 and D[i]["c"] > oh), None)
    if k is None:
        return dict(base, triggered=False, note="No 5-min bar has closed above the 15-min opening range high (%.2f) on %s." % (oh, day))
    entry = round(D[k]["c"], 2)
    stop = floor_cent((oh + ol) / 2)
    if stop >= entry:
        stop = floor_cent(ol)
    risk = entry - stop
    target = round(entry + 2 * risk, 2)
    base.update(triggered=True, entry=entry, stop=stop, target=target, entry_bar=k,
                entry_time=clock12(NSE_OPEN + 5 * (k + 1)))
    # Yahoo leaves NSE's closing minutes (3:15-3:30 PM) mostly empty, so replays run to 3:15 PM (72 bars).
    # A past day counts if it has bar 0 and at least 70 of the 72; a gap is filled with a flat bar.
    SB = SIM_BARS
    sess, sess_days = [], []
    for d in sorted(days):
        if d >= day or 0 not in days[d] or sum(1 for i in range(SB) if i in days[d]) < SB - 2:
            continue
        row = []
        for i in range(SB):
            b = days[d].get(i)
            if b is None:
                pc_ = row[-1]["c"]
                b = {"o": pc_, "h": pc_, "l": pc_, "c": pc_, "v": 0}
            row.append(b)
        sess.append(row)
        sess_days.append(d)
    if len(sess) < 20 or k > SB - 3:
        return dict(base, tm_error="needs 20+ past sessions and a breakout before 3:05 PM (have %d sessions)" % len(sess))
    pool = [[] for _ in range(SB)]
    for Dd in sess:
        for i in range(1, SB):
            pcl = Dd[i - 1]["c"]
            pool[i].append((Dd[i]["o"] / pcl, Dd[i]["h"] / pcl, Dd[i]["l"] / pcl, Dd[i]["c"] / pcl))
    last = SB - 1
    rt = round((target - entry) / risk, 4)

    def slot(rng, i):
        return min(SB - 1, max(1, i + rng.randint(-2, 2)))
    rng = random.Random(19)
    N = 10000
    cnt = {"target": 0, "stop": 0, "close": 0}
    Rs, paths = [], []
    for n in range(N):
        p, out, path = entry, None, [entry]
        for i in range(k + 1, last + 1):
            o, h, l, c = rng.choice(pool[slot(rng, i)])
            hi, lo = p * h, p * l
            if out is None:
                if lo <= stop:
                    out = "stop"
                elif hi >= target:
                    out = "target"
            p *= c
            if n < 160:
                path.append(round(p, 2))
        out = out or "close"
        cnt[out] += 1
        Rs.append(rt if out == "target" else -1.0 if out == "stop" else (p - entry) / risk)
        if n < 160:
            paths.append(path)
    rng = random.Random(19)
    allp = []
    for n in range(2000):
        p, path = entry, [entry]
        for i in range(k + 1, last + 1):
            p *= rng.choice(pool[slot(rng, i)])[3]
            path.append(p)
        allp.append(path)
    bands = []
    for j in range(last - k + 1):
        col = sorted(pp[j] for pp in allp)
        bands.append([round(pctile(col, qq), 2) for qq in (0.05, 0.25, 0.5, 0.75, 0.95)])
    pt, ps = cnt["target"] / N, cnt["stop"] / N
    mc = {"replays": N, "p_target": round(pt, 4), "p_stop": round(ps, 4), "p_neither": round(cnt["close"] / N, 4),
          "avg_R": round(statistics.mean(Rs), 3), "sample_paths": paths, "bands": bands, "pool_sessions": len(sess),
          "pool_from": sess_days[0], "pool_to": sess_days[-1], "until": "15:15",
          "r_at_target": rt}
    base["tm"] = mc
    # history: the same breakout rule on every past session, played on the real bars
    trig = wins = losses = 0
    for Dd in sess:
        h3, l3 = max(Dd[i]["h"] for i in range(3)), min(Dd[i]["l"] for i in range(3))
        kk = next((i for i in range(3, SB - 1) if Dd[i]["c"] > h3), None)
        if kk is None:
            continue
        e = Dd[kk]["c"]
        s_ = floor_cent((h3 + l3) / 2)
        if s_ >= e:
            continue
        t_ = e + 2 * (e - s_)
        trig += 1
        for i in range(kk + 1, SB):
            if Dd[i]["l"] <= s_:
                losses += 1
                break
            if Dd[i]["h"] >= t_:
                wins += 1
                break
    base["history"] = {"sessions": len(sess), "triggered": trig, "wins": wins, "losses": losses}
    even = 1 / (1 + rt)
    d = (pt / (pt + ps) - even) if pt + ps else 0
    head = ("Close to break-even" if abs(d) < .05 else ("Leans toward the target" if d > 0 else "Leans toward the stop") if abs(d) < .15
            else "Strongly toward the target" if d > 0 else "Strongly toward the stop")
    base["verdict"] = "%s: at %gR the target must come first in %.0f %% of replays that hit one side; it did in %.0f %% (target first %.1f %% vs stop first %.1f %%)." % (
        head, round(rt, 2), 100 * even, 100 * (pt / (pt + ps) if pt + ps else 0), 100 * pt, 100 * ps)
    notes = []
    if mc["p_neither"] > 0.40:
        notes.append("%.1f %% of the replays hit neither by 3:15 PM; the price then decides those." % (100 * mc["p_neither"]))
    if abs(d) >= .05 and mc["avg_R"] and (mc["avg_R"] > 0) != (d > 0):
        notes.append("Average R is %+.3f all the same: the replays that hit neither pull it the other way." % mc["avg_R"])
    base["verdict_notes"] = notes
    return base


def build_session_us(sym):
    """Real ORB on the latest session's 5-min bars -> plan -> the plugin's Time Machine."""
    sym = sym.upper()
    text = get(tm.chart_url(sym, "{h}").replace("https://{h}", "https://{h}"))
    now = datetime.datetime.utcnow()
    result = tm.chart_result(text, sym)
    meta, bars, _ = tm.parse_bars(result, now)
    days = tm.split_sessions(bars)
    if not days:
        return {"symbol": sym, "error": "no 5-minute bars from Yahoo"}
    day = max(days)
    D = days[day]
    if not all(i in D for i in range(3)):
        return {"symbol": sym, "error": "the latest session has fewer than 3 bars yet"}
    oh, ol = max(D[i]["h"] for i in range(3)), min(D[i]["l"] for i in range(3))
    bars_out = [{"t": D[i]["start"], "o": D[i]["o"], "h": D[i]["h"], "l": D[i]["l"], "c": D[i]["c"], "v": D[i]["v"]}
                for i in sorted(D)]
    base = {"symbol": sym, "date": day, "or_high": round(oh, 2), "or_low": round(ol, 2),
            "last": meta.get("regularMarketPrice"), "bars": bars_out, "nbars": 78, "status": market_status("us")}
    k = next((i for i in sorted(D) if i >= 3 and D[i]["c"] > oh), None)
    if k is None:
        return dict(base, triggered=False,
                    note="No 5-min bar closed above the 15-min opening range high (%.2f) on %s." % (oh, day))
    entry = round(D[k]["c"], 2)
    stop = floor_cent((oh + ol) / 2)
    if stop >= entry:
        stop = floor_cent(ol)
    risk = entry - stop
    target = round(entry + 2 * risk, 2)
    base.update(triggered=True, entry=entry, stop=stop, target=target, entry_bar=k,
                entry_time=tm.clock12(tm.OPEN_MIN + 5 * (k + 1)))
    if k > tm.SESSION_BARS - 2:
        return dict(base, tm_error="breakout came too late in the day to replay")
    try:
        plan = tm.normalize_plan({"symbol": sym, "date": day, "entry": entry, "stop": stop, "target": target,
                                  "entry_bar": k, "setup": "orb", "stop_rule": "or_mid"})
        doc = tm.time_machine(text, plan, now)
        mc = doc["mc"]
        base["tm"] = {k2: mc[k2] for k2 in ("replays", "p_target", "p_stop", "p_neither", "p_green", "avg_R",
                                           "median_close", "p5_close", "p95_close", "sample_paths", "bands",
                                           "pool_sessions", "pool_from", "pool_to", "r_at_target")}
        h = doc["history"]
        trades = h.get("trades") or []
        base["history"] = {"sessions": h.get("sessions"), "triggered": h.get("triggered"),
                           "wins": sum(1 for t in trades if t.get("outcome") == "target"),
                           "losses": sum(1 for t in trades if t.get("outcome") == "stop")}
        base["verdict"] = doc["verdict"]
        base["verdict_notes"] = doc["verdict_notes"]
    except Exception as e:  # noqa
        base["tm_error"] = str(e)
    return base


# ------------------------------------------------------------ server
class H(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=HERE, **kw)

    def log_message(self, *a):
        pass

    def send_json(self, obj, code=200):
        b = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        try:
            m = "in" if q.get("m", ["us"])[0] == "in" else "us"
            if u.path == "/api/market":
                return self.send_json(cached("market:" + m, 20, lambda: build_market(m)))
            if u.path == "/api/book":
                syms = tuple(sorted({x.strip().upper() for x in q.get("s", [""])[0].split(",") if x.strip()}))[:20]
                return self.send_json(cached("book:%s:%s" % (m, ",".join(syms)), 0.25, lambda: build_book(m, syms)))
            if u.path == "/api/charges":
                if ON_VERCEL or ANGEL.read_cfg():
                    return self.send_json({"error": "Angel One charges API needs the local version with angel_config.json"}, 409)
                sym = q.get("sym", [""])[0].strip().upper()
                side = "SELL" if q.get("side", ["BUY"])[0].upper() == "SELL" else "BUY"
                qty, px = int(float(q.get("q", ["0"])[0])), float(q.get("px", ["0"])[0])
                prod = q.get("product", ["INTRADAY"])[0].upper()
                if prod not in ("INTRADAY", "DELIVERY", "CARRYFORWARD", "MARGIN"):
                    prod = "INTRADAY"
                key = "chg:%s:%s:%d:%.2f:%s" % (sym, side, qty, px, prod)
                return self.send_json(cached(key, 300, lambda: ANGEL.estimate_charges(sym, side, qty, px, prod)))
            if u.path == "/api/scan":
                return self.send_json(cached("scan", 2 if STREAM.live() else 5, build_scan))
            if u.path == "/api/fnop/depth":
                if not angel_live():
                    return self.send_json({"error": "Bookmap needs Angel One's live order book (local version, connected)."}, 409)
                sym = q.get("sym", [""])[0].strip().upper()
                ANGEL.master.load()
                t = ANGEL.master.nfo_sym.get(sym)
                if not t:
                    return self.send_json({"error": "unknown contract " + sym}, 404)
                d = sq("NFO", t, stream.SNAP)
                if not d or "buy" not in d:
                    return self.send_json({"sym": sym, "waiting": True})
                return self.send_json({"sym": sym, "ltp": d["ltp"], "vol": d.get("vol"), "oi": d.get("oi"), "buy": d["buy"],
                                       "sell": d["sell"], "tbq": d.get("tbq"), "tsq": d.get("tsq"), "ts": d.get("ts"), "t": time.time()})
            if u.path == "/api/fnop/underlyings":
                return self.send_json(cached("fnop:u", 3600, ANGEL.underlyings))
            if u.path == "/api/fnop/board":
                name = q.get("name", ["NIFTY"])[0].upper().strip()
                exp = q.get("expiry", [""])[0]
                width = max(3, min(15, int(q.get("width", ["8"])[0])))
                return self.send_json(cached("fnop:b:%s:%s:%d" % (name, exp, width), 0.3 if STREAM.live() else 1, lambda: fno_board(name, exp, width)))
            if u.path == "/api/fnop/ltp":
                syms = tuple(sorted({x.strip().upper() for x in q.get("s", [""])[0].split(",") if x.strip()}))[:40]
                def _l():
                    p, src = fno_ltps(list(syms))
                    return {"p": p, "src": src, "t": time.time()}
                return self.send_json(cached("fnop:l:" + ",".join(syms), 0.3 if STREAM.live() else 1, _l))
            if u.path == "/api/ticks":
                extra = tuple(sorted({x.strip().upper() for x in q.get("x", [""])[0].split(",") if x.strip()}))[:40]
                return self.send_json(cached("ticks:%s:%s" % (m, ",".join(extra)), 1, lambda: build_ticks(m, extra)))
            if u.path == "/api/clocks":
                return self.send_json(cached("clocks", 15, build_clocks))
            if ON_VERCEL and (u.path.startswith("/api/angel/") or u.path.startswith("/api/fno/")):
                return self.send_json({"configured": False, "hosted": True, "missing": [], "connected": False,
                                       "error": HOSTED_MSG, "setup": True}, 200 if u.path.startswith("/api/angel/") else 409)
            if u.path == "/api/angel/status":
                return self.send_json(ANGEL.status())
            if u.path == "/api/angel/connect":
                missing = ANGEL.read_cfg()
                if missing:
                    return self.send_json({"ok": False, "error": "fill in angel_config.json: " + ", ".join(missing)})
                try:
                    ANGEL.jwt = None
                    ANGEL.login()
                except Exception as e:  # noqa
                    return self.send_json({"ok": False, "error": str(e)})
                ANGEL.kick()
                return self.send_json({"ok": True})
            if u.path.startswith("/api/fno/"):
                if ANGEL.read_cfg():
                    return self.send_json({"error": "Angel One is not set up yet (angel_config.json)", "setup": True}, 409)
                if u.path == "/api/fno/underlyings":
                    return self.send_json(cached("fno:u", 3600, ANGEL.underlyings))
                if u.path == "/api/fno/futures":
                    return self.send_json(cached("fno:f", 20, ANGEL.futures_board))
                if u.path == "/api/fno/chain":
                    name = q.get("name", ["NIFTY"])[0].upper()
                    exp = q.get("expiry", [""])[0]
                    width = max(5, min(30, int(q.get("width", ["15"])[0])))
                    return self.send_json(cached("fno:c:%s:%s:%d" % (name, exp, width), 8, lambda: ANGEL.chain(name, exp or None, width)))
            if u.path == "/api/news":
                syms = [s.strip() for s in (q.get("s", ["SPY"])[0]).split(",") if s.strip()][:8]
                return self.send_json(cached("news:" + ",".join(syms), 180, lambda: build_news(syms)))
            if u.path == "/api/session":
                sym = q.get("sym", ["SPY"])[0].strip().upper()[:10]
                return self.send_json(cached("sess:%s:%s" % (m, sym), 60, lambda: build_session(sym, m)))
        except Exception as e:  # noqa
            return self.send_json({"error": str(e)}, 502)
        return super().do_GET()


if __name__ == "__main__":
    print("plugin:", ROOT)
    ANGEL.start(lambda: market_status("in", time.time())["open"])
    STREAM.start()
    print("Angel One:", "configured" if not ANGEL.read_cfg() else "not configured (fill angel_config.json)")
    print("Day Trader Terminal on http://127.0.0.1:%d  (Ctrl+C to stop)" % PORT)
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
