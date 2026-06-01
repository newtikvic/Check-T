"""
CASCADE v9 — Profitability-First Architecture
Core philosophy:
  - Only trigger on STRUCTURAL breakouts, not random candle noise
  - Stop placed OUTSIDE market structure, not inside it
  - Signal only fires when price, volume, structure AND momentum ALL align
  - Fewer signals, higher win rate
"""
from __future__ import annotations
import asyncio, logging, os, time, traceback
from contextlib import asynccontextmanager

import httpx
import numpy as np
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("cascade")

MEXC_CONTRACT = "https://contract.mexc.com"
MEXC_SPOT     = "https://api.mexc.com"

# ── Config ────────────────────────────────────────────────────────────────────
CANDLE_LIMIT  = 120           # enough for all lookbacks
POLL_INTERVAL = 60
MIN_CANDLES   = 50            # need enough history for reliable percentiles

# Universe — major liquid pairs only
MIN_VOL_24H   = 80_000_000   # $80M+ daily volume
TOP_N         = 40            # top 40 only — quality over quantity

# ── STRUCTURAL BREAKOUT CONDITIONS ────────────────────────────────────────────
# 1. Consolidation: last 8 candles must have range < 1.2× ATR (tight base)
CONSOL_CANDLES   = 8
CONSOL_ATR_MULT  = 1.2        # strict — must be genuinely compressed

# 2. Breakout candle: body must be in top 15% of last 50 candle bodies
BODY_PERCENTILE  = 85         # current body > 85th percentile historical body

# 3. Volume confirmation: volume must be in top 20% of last 50 candles
VOL_PERCENTILE   = 80         # current volume > 80th percentile

# 4. Momentum: breakout candle must close in top 20% (LONG) or bottom 20% (SHORT) of range
CLOSE_POS_LONG   = 0.80       # close in top 20% of candle range
CLOSE_POS_SHORT  = 0.20       # close in bottom 20%

# 5. Trend filter: price must be above 20 EMA for LONG, below for SHORT
EMA_PERIOD       = 20

# 6. Structure: breakout must exceed the high/low of the consolidation range
# (price must actually break ABOVE the 8-candle consolidation high for LONG)
REQUIRE_STRUCTURE_BREAK = True

# ── STOP PLACEMENT ────────────────────────────────────────────────────────────
# Stop = beyond the FULL consolidation range low/high, not just ATR
# This puts stop OUTSIDE market structure
ATR_PERIOD       = 14
SL_BUFFER_ATR    = 0.3        # extra buffer beyond consolidation extreme

# ── QUALITY GATES ─────────────────────────────────────────────────────────────
MIN_RR           = 2.0        # minimum 1:2 R:R to take the trade
TP_RR            = (2.0, 3.0, 5.0)  # aggressive upside targets
MIN_ATR_PCT      = 0.005      # ATR must be ≥ 0.5% of price
MIN_ENTRY_PRICE  = 0.50       # ignore sub-50-cent tokens
MIN_RISK_PCT     = 0.004      # risk distance must be ≥ 0.4% of entry
MAX_RISK_PCT     = 0.06       # risk distance must be ≤ 6% (no lottery tickets)

# Order book confirmation
OB_NEAR_PCT      = 0.005      # 0.5% from mid
BID_LONG_MIN     = 0.55       # 55% bid depth for LONG
ASK_SHORT_MIN    = 0.55       # 55% ask depth for SHORT

# Signal management
MAX_SIG          = 30         # fewer, higher quality
TTL              = 45 * 60
FUND_EXT         = 0.005
SL_FUND          = 0.25

# ── State ─────────────────────────────────────────────────────────────────────
class St:
    def __init__(self):
        self.candles:  dict[str, list] = {}
        self.ob:       dict[str, dict] = {}
        self.funding:  dict[str, float]= {}
        self.signals:  dict[str, dict] = {}  # keyed by symbol — one per symbol
        self.disabled  = False
        self.cycles    = 0
        self.symbols:  list[str] = []
        self.queues:   list[asyncio.Queue] = []
        self.lock      = asyncio.Lock()
        self.drop_log: dict[str, str] = {}
        self.pass_log: dict[str, str] = {}
        self.data_source = "initialising"

    def add_q(self):
        q=asyncio.Queue(maxsize=300); self.queues.append(q); return q
    def rm_q(self, q):
        try: self.queues.remove(q)
        except ValueError: pass
    async def push(self, msg):
        dead=[]
        for q in self.queues:
            try: q.put_nowait(msg)
            except asyncio.QueueFull: dead.append(q)
        for q in dead: self.rm_q(q)

st = St()

# ── HTTP ──────────────────────────────────────────────────────────────────────
HDR = {"User-Agent":"Mozilla/5.0 cascade/9.0","Accept":"application/json"}

async def get_json(client, url, params=None, retries=3):
    for i in range(retries):
        try:
            r = await client.get(url, params=params, timeout=20, headers=HDR)
            if r.status_code in (403,451):
                log.warning(f"Blocked {r.status_code}: {url}")
                return None
            r.raise_for_status()
            return r.json()
        except httpx.HTTPStatusError: return None
        except Exception as e:
            if i==retries-1: log.debug(f"GET fail: {e}"); return None
            await asyncio.sleep(2**i)
    return None

# ── Universe ──────────────────────────────────────────────────────────────────
async def fetch_universe(client) -> tuple[list[str], bool]:
    # Try futures
    data = await get_json(client, f"{MEXC_CONTRACT}/api/v1/contract/ticker")
    if data and data.get("success"):
        pairs = []
        for t in data.get("data",[]):
            sym = t.get("symbol","")
            if not sym.endswith("_USDT"): continue
            lp  = float(t.get("lastPrice","0") or 0)
            vol = float(t.get("volume24","0") or 0)
            vol_usdt = vol * lp
            if vol_usdt < MIN_VOL_24H: continue
            pairs.append((sym, vol_usdt))
        pairs.sort(key=lambda x:x[1], reverse=True)
        syms = [p[0] for p in pairs[:TOP_N]]
        if syms:
            log.info(f"Universe: {len(syms)} futures symbols")
            st.data_source = "MEXC Futures"
            return syms, True

    # Spot fallback
    data = await get_json(client, f"{MEXC_SPOT}/api/v3/ticker/24hr")
    if data and isinstance(data, list):
        pairs = []
        for t in data:
            sym = t.get("symbol","")
            if not sym.endswith("USDT"): continue
            vol = float(t.get("quoteVolume","0") or 0)
            lp  = float(t.get("lastPrice","0") or 0)
            if vol < MIN_VOL_24H or lp < MIN_ENTRY_PRICE: continue
            pairs.append((sym, vol))
        pairs.sort(key=lambda x:x[1], reverse=True)
        syms = [p[0] for p in pairs[:TOP_N]]
        if syms:
            log.info(f"Universe: {len(syms)} spot symbols")
            st.data_source = "MEXC Spot"
            return syms, False

    return [], False

# ── Candles ───────────────────────────────────────────────────────────────────
async def fetch_candles_futures(client, sym):
    end=int(time.time()); start=end-CANDLE_LIMIT*15*60
    data=await get_json(client,f"{MEXC_CONTRACT}/api/v1/contract/kline/{sym}",
                        params={"interval":"Min15","start":start,"end":end})
    if not data or not data.get("success"): return []
    raw=data.get("data",{})
    times=raw.get("time",[]); opens=raw.get("open",[]); highs=raw.get("high",[])
    lows=raw.get("low",[]); closes=raw.get("close",[]); vols=raw.get("vol",[])
    now_ms=int(time.time()*1000); iv=15*60*1000
    out=[]
    for i in range(len(times)):
        try:
            ts=int(times[i])*1000
            if ts+iv>now_ms: continue
            out.append({"ts":ts,"o":float(opens[i]),"h":float(highs[i]),
                        "l":float(lows[i]),"c":float(closes[i]),"v":float(vols[i])})
        except: continue
    return out

async def fetch_candles_spot(client, sym):
    data=await get_json(client,f"{MEXC_SPOT}/api/v3/klines",
                        params={"symbol":sym,"interval":"15m","limit":CANDLE_LIMIT})
    if not data or not isinstance(data,list): return []
    now_ms=int(time.time()*1000); iv=15*60*1000
    out=[]
    for row in data[:-1]:
        try:
            ts=int(row[0])
            if ts+iv>now_ms: continue
            out.append({"ts":ts,"o":float(row[1]),"h":float(row[2]),
                        "l":float(row[3]),"c":float(row[4]),"v":float(row[5])})
        except: continue
    return out

async def fetch_ob_futures(client, sym):
    data=await get_json(client,f"{MEXC_CONTRACT}/api/v1/contract/depth/{sym}",
                        params={"limit":10})
    if not data or not data.get("success"): return {}
    d=data.get("data",{})
    return {"bids":[[float(b[0]),float(b[1])] for b in d.get("bids",[])],
            "asks":[[float(a[0]),float(a[1])] for a in d.get("asks",[])]}

async def fetch_ob_spot(client, sym):
    data=await get_json(client,f"{MEXC_SPOT}/api/v3/depth",
                        params={"symbol":sym,"limit":10})
    if not data: return {}
    return {"bids":[[float(b[0]),float(b[1])] for b in data.get("bids",[])],
            "asks":[[float(a[0]),float(a[1])] for a in data.get("asks",[])]}

# ── Core Indicators ───────────────────────────────────────────────────────────
def ema(candles, period=EMA_PERIOD):
    closes = [c["c"] for c in candles]
    if len(closes) < period: return closes[-1]
    k = 2/(period+1)
    e = sum(closes[:period])/period
    for p in closes[period:]:
        e = p*k + e*(1-k)
    return e

def atr(candles, period=ATR_PERIOD):
    if len(candles)<period+1: return 0.0
    b=candles[-(period+1):]
    h=np.array([c["h"] for c in b]); l=np.array([c["l"] for c in b])
    c=np.array([c["c"] for c in b])
    tr=np.maximum(h[1:]-l[1:],np.maximum(np.abs(h[1:]-c[:-1]),np.abs(l[1:]-c[:-1])))
    return float(tr.mean())

def check_tight_consolidation(candles):
    """
    Last CONSOL_CANDLES must be within a tight ATR channel.
    Returns (passes, consol_high, consol_low)
    """
    if len(candles) < ATR_PERIOD + CONSOL_CANDLES + 2:
        return False, 0, 0, "insufficient_history"
    a = atr(candles)
    if a == 0: return False, 0, 0, "zero_atr"
    # Consolidation window = candles[-CONSOL_CANDLES-1:-1] (before trigger candle)
    win = candles[-(CONSOL_CANDLES+1):-1]
    c_high = max(c["h"] for c in win)
    c_low  = min(c["l"] for c in win)
    c_range = c_high - c_low
    # Range must be tight relative to ATR
    if c_range > CONSOL_ATR_MULT * a:
        return False, c_high, c_low, f"range={c_range:.5f} > {CONSOL_ATR_MULT}×atr={a:.5f}"
    return True, c_high, c_low, "ok"

def check_breakout_candle(candles):
    """
    Current candle body must be in top BODY_PERCENTILE of last 50 bodies.
    Volume must be in top VOL_PERCENTILE of last 50 volumes.
    Returns (passes, ver, body_pct, reason)
    """
    window = 50
    if len(candles) < window + 1:
        return False, 0, 0, f"need {window+1}"
    hist    = candles[-(window+1):-1]
    current = candles[-1]
    hist_bodies = np.array([abs(c["c"]-c["o"]) for c in hist])
    hist_vols   = np.array([c["v"] for c in hist])
    cur_body    = abs(current["c"]-current["o"])
    cur_vol     = current["v"]
    body_pct    = float(np.percentile(hist_bodies, BODY_PERCENTILE))
    vol_pct     = float(np.percentile(hist_vols,   VOL_PERCENTILE))
    avg_vol     = float(hist_vols.mean())
    ver         = cur_vol / avg_vol if avg_vol > 0 else 0
    if cur_body <= body_pct:
        return False, ver, cur_body/body_pct if body_pct>0 else 0, \
               f"body={cur_body:.6f} ≤ p{BODY_PERCENTILE}={body_pct:.6f}"
    if cur_vol <= vol_pct:
        return False, ver, 0, \
               f"vol={cur_vol:.2f} ≤ p{VOL_PERCENTILE}={vol_pct:.2f}"
    return True, round(ver,4), round(cur_body/body_pct,3), "ok"

def check_close_position(candle, direction):
    """Candle must close in top/bottom 20% of its range."""
    h,l,c = candle["h"], candle["l"], candle["c"]
    rng = h-l
    if rng == 0: return False, 0.5
    cp = (c-l)/rng
    if direction=="LONG"  and cp >= CLOSE_POS_LONG:  return True, round(cp,3)
    if direction=="SHORT" and cp <= CLOSE_POS_SHORT: return True, round(cp,3)
    return False, round(cp,3)

def check_ema_trend(candles, direction):
    """Price must be on correct side of EMA."""
    e   = ema(candles)
    cur = candles[-1]["c"]
    if direction=="LONG"  and cur > e: return True, round(e,8)
    if direction=="SHORT" and cur < e: return True, round(e,8)
    return False, round(e,8)

def check_structure_break(candle, consol_high, consol_low, direction):
    """Breakout candle must close BEYOND the consolidation range."""
    if direction=="LONG"  and candle["c"] > consol_high: return True
    if direction=="SHORT" and candle["c"] < consol_low:  return True
    return False

def get_ob_bias(ob, price):
    if not ob: return 0.5, 0.5
    near = price * OB_NEAR_PCT
    bl = sum(b[0]*b[1] for b in ob.get("bids",[]) if abs(b[0]-price)<=near)
    al = sum(a[0]*a[1] for a in ob.get("asks",[]) if abs(a[0]-price)<=near)
    tot = bl+al
    if tot==0: return 0.5, 0.5
    return round(bl/tot,4), round(al/tot,4)

def build_levels(candles, direction, consol_high, consol_low, f_ext=False):
    """
    Stop = beyond consolidation range + ATR buffer
    This places stop OUTSIDE the base structure.
    """
    a      = atr(candles)
    cd     = candles[-1]
    entry  = cd["c"]
    buf    = SL_BUFFER_ATR * a * (1+SL_FUND if f_ext else 1)

    if direction=="LONG":
        sl = consol_low - buf      # below the entire consolidation base
        r  = entry - sl
    else:
        sl = consol_high + buf     # above the entire consolidation top
        r  = sl - entry

    if r <= 0: return None, "r_zero"

    # Quality gates
    atr_pct  = a/entry if entry>0 else 0
    risk_pct = r/entry if entry>0 else 0

    if atr_pct  < MIN_ATR_PCT:   return None, f"atr_pct={atr_pct:.4f}<{MIN_ATR_PCT}"
    if entry    < MIN_ENTRY_PRICE: return None, f"price={entry}<{MIN_ENTRY_PRICE}"
    if risk_pct < MIN_RISK_PCT:   return None, f"risk_pct={risk_pct:.4f}<{MIN_RISK_PCT}"
    if risk_pct > MAX_RISK_PCT:   return None, f"risk_pct={risk_pct:.4f}>{MAX_RISK_PCT}"

    tps = [round(entry+m*r if direction=="LONG" else entry-m*r, 8) for m in TP_RR]
    if direction=="LONG"  and tps[0]<=entry: return None,"tp_below_entry"
    if direction=="SHORT" and tps[0]>=entry: return None,"tp_above_entry"

    return {
        "entry":           round(entry,8),
        "stop_loss":       round(sl,8),
        "tp1":  tps[0], "tp2": tps[1], "tp3": tps[2],
        "risk_distance":   round(r,8),
        "risk_pct":        round(risk_pct*100,3),
        "atr":             round(a,8),
        "consol_high":     round(consol_high,8),
        "consol_low":      round(consol_low,8),
    }, "ok"

# ── Scan ──────────────────────────────────────────────────────────────────────
async def scan():
    if st.disabled or not st.symbols: return
    candidates=[]
    drop={"candles":0,"dup":0,"consol":0,"breakout":0,
          "close_pos":0,"ema":0,"structure":0,"ob":0,"levels":0}
    st.drop_log.clear(); st.pass_log.clear()
    now=int(time.time())

    for sym in st.symbols:
        candles = st.candles.get(sym,[])
        ob      = st.ob.get(sym,{})

        if len(candles) < MIN_CANDLES:
            drop["candles"]+=1
            st.drop_log[sym]=f"only {len(candles)} candles"; continue

        # Skip if unexpired signal already exists
        if sym in st.signals and st.signals[sym].get("expiry",0) > now:
            drop["dup"]+=1; continue

        try:
            cd = candles[-1]

            # Determine direction from candle body
            direction = "LONG" if cd["c"] > cd["o"] else "SHORT"
            if cd["c"] == cd["o"]:
                st.drop_log[sym]="doji"; continue

            # ── 1. Tight consolidation base ──
            consol_ok, c_high, c_low, reason = check_tight_consolidation(candles)
            if not consol_ok:
                drop["consol"]+=1; st.drop_log[sym]=f"consol:{reason}"; continue

            # ── 2. Breakout candle quality ──
            bk_ok, ver, body_ratio, reason = check_breakout_candle(candles)
            if not bk_ok:
                drop["breakout"]+=1; st.drop_log[sym]=f"breakout:{reason}"; continue

            # ── 3. Close position in candle range ──
            cp_ok, close_pos = check_close_position(cd, direction)
            if not cp_ok:
                drop["close_pos"]+=1
                st.drop_log[sym]=f"close_pos={close_pos} dir={direction}"; continue

            # ── 4. EMA trend filter ──
            ema_ok, ema_val = check_ema_trend(candles, direction)
            if not ema_ok:
                drop["ema"]+=1
                st.drop_log[sym]=f"wrong_side_ema={ema_val:.6f} price={cd['c']:.6f}"; continue

            # ── 5. Structure break ──
            if REQUIRE_STRUCTURE_BREAK:
                sb_ok = check_structure_break(cd, c_high, c_low, direction)
                if not sb_ok:
                    drop["structure"]+=1
                    st.drop_log[sym]=f"no_struct_break c={cd['c']:.6f} ch={c_high:.6f} cl={c_low:.6f}"
                    continue

            # ── 6. Order book confirmation ──
            bid_r, ask_r = get_ob_bias(ob, cd["c"])
            if direction=="LONG"  and bid_r < BID_LONG_MIN:
                drop["ob"]+=1; st.drop_log[sym]=f"ob_bid={bid_r}<{BID_LONG_MIN}"; continue
            if direction=="SHORT" and ask_r < ASK_SHORT_MIN:
                drop["ob"]+=1; st.drop_log[sym]=f"ob_ask={ask_r}<{ASK_SHORT_MIN}"; continue

            # ── 7. Build levels ──
            f_ext  = abs(st.funding.get(sym,0)) >= FUND_EXT
            levels, reason = build_levels(candles, direction, c_high, c_low, f_ext)
            if levels is None:
                drop["levels"]+=1; st.drop_log[sym]=reason; continue

            # ── Certainty Index ──
            ob_delta = bid_r if direction=="LONG" else ask_r
            ci = round(ver * ob_delta * body_ratio, 4)

            st.pass_log[sym] = (f"dir={direction} ci={ci:.4f} ver={ver:.2f} "
                                f"body×={body_ratio:.2f} entry={levels['entry']} "
                                f"risk={levels['risk_pct']}%")
            candidates.append({
                "symbol":          sym,
                "direction":       direction,
                "certainty_index": ci,
                "ver":             ver,
                "body_ratio":      body_ratio,
                "bid_ratio":       bid_r,
                "ask_ratio":       ask_r,
                "close_pos":       close_pos,
                "funding_extreme": f_ext,
                "timestamp":       now,
                "expiry":          now + TTL,
                **levels,
            })

        except Exception as e:
            st.drop_log[sym]=f"exception:{e}"; continue

    candidates.sort(key=lambda x:x["certainty_index"], reverse=True)
    top=candidates[:MAX_SIG]

    async with st.lock:
        for sym in [s for s,v in st.signals.items() if v["expiry"]<now]:
            del st.signals[sym]
        for sig in top:
            sig["_key"]=sig["symbol"]
            st.signals[sig["symbol"]]=sig

    for sig in top: await st.push({"type":"NEW_SIGNAL",**sig})

    st.cycles+=1
    total_drop=sum(drop.values())
    log.info(
        f"Cycle {st.cycles} | {len(st.symbols)} scanned | "
        f"dropped {total_drop} → "
        f"c:{drop['candles']} dup:{drop['dup']} "
        f"consol:{drop['consol']} bk:{drop['breakout']} "
        f"cp:{drop['close_pos']} ema:{drop['ema']} "
        f"sb:{drop['structure']} ob:{drop['ob']} lvl:{drop['levels']} | "
        f"signals:{len(top)} cached:{len(st.signals)}"
    )

# ── Refresh ───────────────────────────────────────────────────────────────────
async def refresh(client, sym, use_futures):
    if use_futures:
        c=await fetch_candles_futures(client,sym)
        if not c: c=await fetch_candles_spot(client,sym.replace("_USDT","USDT"))
        o=await fetch_ob_futures(client,sym)
        if not o: o=await fetch_ob_spot(client,sym.replace("_USDT","USDT"))
    else:
        c=await fetch_candles_spot(client,sym)
        o=await fetch_ob_spot(client,sym)
    if c: st.candles[sym]=c
    if o: st.ob[sym]=o

# ── Poll loop ─────────────────────────────────────────────────────────────────
async def polling_loop():
    limits=httpx.Limits(max_connections=40,max_keepalive_connections=20)
    async with httpx.AsyncClient(limits=limits,follow_redirects=True) as client:
        syms,use_futures=await fetch_universe(client)
        if not syms: log.error("No symbols"); return
        st.symbols=syms

        log.info(f"Loading {len(syms)} symbols…")
        sem=asyncio.Semaphore(12)
        async def _load(s):
            async with sem: await refresh(client,s,use_futures)
        await asyncio.gather(*[_load(s) for s in syms])
        ready=sum(1 for s in syms if len(st.candles.get(s,[]))>=MIN_CANDLES)
        log.info(f"Ready: {ready}/{len(syms)} ≥{MIN_CANDLES} candles")
        await scan()

        while True:
            try:
                await asyncio.sleep(POLL_INTERVAL)
                sem2=asyncio.Semaphore(12)
                async def _ref(s):
                    async with sem2: await refresh(client,s,use_futures)
                await asyncio.gather(*[_ref(s) for s in st.symbols])
                await scan()
                if st.cycles%10==0:
                    new,_=await fetch_universe(client)
                    if new: st.symbols=new
            except asyncio.CancelledError: return
            except Exception as e:
                log.error(f"Poll:{e}\n{traceback.format_exc()}"); await asyncio.sleep(30)

# ── App ───────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("=== CASCADE v9 starting ===")
    task=asyncio.create_task(polling_loop())
    app.state.task=task
    yield
    task.cancel()
    try: await task
    except asyncio.CancelledError: pass

app=FastAPI(title="CASCADE v9",version="9.0.0",lifespan=lifespan)
app.add_middleware(CORSMiddleware,allow_origins=["*"],allow_methods=["*"],allow_headers=["*"])

@app.get("/",response_class=HTMLResponse)
async def root():
    p=os.path.join(os.path.dirname(os.path.abspath(__file__)),"dashboard.html")
    if os.path.exists(p): return HTMLResponse(open(p,encoding="utf-8").read())
    return HTMLResponse("<h1 style='color:#00e5a0;background:#050709;font-family:monospace;"
                        "height:100vh;margin:0;display:flex;align-items:center;"
                        "justify-content:center'>CASCADE v9 LIVE</h1>")

@app.get("/api/signals")
async def get_signals():
    async with st.lock:
        now=int(time.time())
        live=[v for v in st.signals.values() if v["expiry"]>now]
        live.sort(key=lambda x:x.get("certainty_index",0),reverse=True)
    return JSONResponse({"count":len(live),"signals":live,
                         "engine_disabled":st.disabled,"cycles":st.cycles,
                         "data_source":st.data_source,"timestamp":now})

@app.get("/api/health")
async def health():
    ready=sum(1 for s in st.symbols if len(st.candles.get(s,[]))>=MIN_CANDLES)
    return JSONResponse({"status":"ok" if not st.disabled else "disabled",
        "cached_signals":len(st.signals),"symbols_tracked":len(st.symbols),
        "symbols_ready":ready,"cycles_run":st.cycles,
        "data_source":st.data_source,"poll_interval_s":POLL_INTERVAL})

@app.get("/api/debug")
async def debug():
    counts={s:len(st.candles.get(s,[])) for s in st.symbols}
    return JSONResponse({"cycles":st.cycles,"cached_signals":len(st.signals),
        "symbols_tracked":len(st.symbols),
        "symbols_ready":sum(1 for v in counts.values() if v>=MIN_CANDLES),
        "data_source":st.data_source,
        "last_passed":st.pass_log,
        "last_dropped":dict(list(st.drop_log.items())[:50]),
        "active_signals":{k:{"dir":v["direction"],"ci":v["certainty_index"],
            "entry":v["entry"],"risk_pct":v.get("risk_pct"),"expiry":v["expiry"]}
            for k,v in st.signals.items()}})

@app.websocket("/api/stream")
async def ws_ep(ws:WebSocket):
    await ws.accept(); q=st.add_q()
    try:
        async with st.lock:
            now=int(time.time())
            snap=[v for v in st.signals.values() if v["expiry"]>now]
            snap.sort(key=lambda x:x.get("certainty_index",0),reverse=True)
        await ws.send_json({"type":"SNAPSHOT","signals":snap,"timestamp":int(time.time())})
        while True:
            try:
                msg=await asyncio.wait_for(q.get(),timeout=25.0)
                await ws.send_json(msg)
            except asyncio.TimeoutError:
                await ws.send_json({"type":"PING","ts":int(time.time())})
    except WebSocketDisconnect: pass
    except Exception as e: log.debug(f"WS:{e}")
    finally: st.rm_q(q)

if __name__=="__main__":
    uvicorn.run("momentum_scanner:app",host="0.0.0.0",
                port=int(os.getenv("PORT",8000)),
                loop="uvloop",log_level="info",workers=1)
