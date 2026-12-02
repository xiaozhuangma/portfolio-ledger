#!/usr/bin/env python3
"""Live market data, fund NAV, FX, benchmark, and TWR calculation service."""

from __future__ import annotations

import json
import re
import ssl
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

CST = timezone(timedelta(hours=8))
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
    "Referer": "https://fund.eastmoney.com/",
}
SSL_CTX = ssl.create_default_context()

# In-memory cache for benchmark history: {(start_date): (ts, payload)}
_BENCHMARK_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
BENCHMARK_TTL_SEC = 1200

BENCHMARK_DEFS = [
    ("csi300", "1.000300", "沪深300"),
    ("hstech", "124.HSTECH", "恒生科技"),
    ("ndx100", "100.NDX100", "纳斯达克100"),
]


def now_cst() -> datetime:
    return datetime.now(CST)


def today_cst_str() -> str:
    return now_cst().strftime("%Y-%m-%d")


def _http_get(url: str, timeout: float = 8.0, encoding: str = "utf-8", retries: int = 1) -> str:
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
                raw = resp.read()
            return raw.decode(encoding, errors="replace")
        except Exception as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(0.35)
    raise last_err if last_err else RuntimeError(f"Failed fetching {url}")


def normalize_tencent_symbol(ticker: str | None, currency: str = "HKD") -> str | None:
    """Convert tickers like '09888.HK', '510310.SH', 'AAPL', 'sh510310' into Tencent qt symbols."""
    if not ticker:
        return None
    t = ticker.strip()
    if not t:
        return None
    low = t.lower()
    if re.match(r"^(hk|sh|sz|us|wh)[a-z0-9._-]+$", low):
        prefix = low[:2]
        rest = t[2:]
        if prefix == "hk" and rest.isdigit():
            return f"hk{rest.zfill(5)}"
        if prefix == "us":
            return f"us{rest.upper()}"
        return f"{prefix}{rest}"
    up = t.upper()
    if up.endswith(".HK"):
        code = up[:-3]
        return f"hk{code.zfill(5) if code.isdigit() else code}"
    if up.endswith(".SH") or up.endswith(".SS"):
        return f"sh{up.split('.')[0]}"
    if up.endswith(".SZ"):
        return f"sz{up.split('.')[0]}"
    if up.endswith(".US"):
        return f"us{up[:-3]}"
    if up.isdigit():
        if currency == "HKD" or len(up) <= 5:
            return f"hk{up.zfill(5)}"
        if up.startswith(("5", "6")):
            return f"sh{up}"
        return f"sz{up}"
    if re.match(r"^[A-Z][A-Z0-9.-]{0,6}$", up):
        return f"us{up}"
    return None


def _parse_quote_date(raw_time: str) -> str:
    s = (raw_time or "").strip()
    m = re.search(r"(\d{4})[-/](\d{2})[-/](\d{2})", s)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m2 = re.match(r"^(\d{4})(\d{2})(\d{2})", s)
    if m2:
        return f"{m2.group(1)}-{m2.group(2)}-{m2.group(3)}"
    return today_cst_str()


def _format_quote_time(raw_time: str) -> str:
    s = (raw_time or "").strip()
    m = re.match(r"^(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})$", s)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)} {m.group(4)}:{m.group(5)}:{m.group(6)}"
    return s.replace("/", "-")


def fetch_tencent_quotes(symbols: list[str]) -> dict[str, dict[str, Any]]:
    """Batch fetch real-time quotes and FX rates from Tencent qt.gtimg.cn."""
    unique = [s for s in dict.fromkeys(symbols) if s]
    if not unique:
        return {}
    url = f"https://qt.gtimg.cn/q={','.join(unique)}"
    text = _http_get(url, timeout=8.0, encoding="gbk", retries=1)
    result: dict[str, dict[str, Any]] = {}

    for line in text.strip().splitlines():
        m = re.match(r'^v_([^=]+)="([^"]*)";?', line.strip())
        if not m:
            continue
        sym, payload = m.group(1), m.group(2)
        if not payload:
            continue
        parts = payload.split("~")

        if sym.startswith("wh") and len(parts) >= 15:
            try:
                rate = float(parts[3])
                prev = float(parts[6]) if parts[6] else rate
                chg_pct = float(parts[13]) if parts[13] else ((rate - prev) / prev * 100 if prev else 0.0)
                qdate = _parse_quote_date(parts[-1] if parts[-1] else parts[5])
                qtime = _format_quote_time(parts[5]) if parts[5] else qdate
                result[sym] = {
                    "symbol": sym,
                    "name": parts[1],
                    "price": rate,
                    "prevClose": prev,
                    "changePct": round(chg_pct, 4),
                    "quoteDate": qdate,
                    "quoteTime": qtime,
                }
            except (ValueError, IndexError):
                continue
        elif len(parts) > 33:
            try:
                price = float(parts[3])
                prev = float(parts[4]) if parts[4] else price
                chg_pct = float(parts[32]) if parts[32] else ((price - prev) / prev * 100 if prev else 0.0)
                raw_t = parts[30]
                if price <= 0 and prev > 0:
                    price = prev
                result[sym] = {
                    "symbol": sym,
                    "name": parts[1],
                    "code": parts[2],
                    "price": price,
                    "prevClose": prev,
                    "changePct": round(chg_pct, 3),
                    "quoteDate": _parse_quote_date(raw_t),
                    "quoteTime": _format_quote_time(raw_t),
                }
            except (ValueError, IndexError):
                continue
    return result


def fetch_fx_fallback(base: str = "HKD", target: str = "CNY") -> float | None:
    try:
        txt = _http_get(f"https://open.er-api.com/v6/latest/{base}", timeout=6.0, retries=0)
        data = json.loads(txt)
        rate = (data.get("rates") or {}).get(target)
        return float(rate) if rate else None
    except Exception:
        return None


def fetch_fund_latest_nav(fund_code: str) -> dict[str, Any] | None:
    """Fetch official latest NAV and previous NAV for a China mutual fund."""
    code = re.sub(r"\D", "", str(fund_code or ""))
    if len(code) != 6:
        return None

    # Primary: Eastmoney lsjz JSON (tiny response, fast)
    try:
        url = f"https://api.fund.eastmoney.com/f10/lsjz?fundCode={code}&pageIndex=1&pageSize=3"
        data = json.loads(_http_get(url, timeout=6.0, retries=1))
        rows = (data.get("Data") or {}).get("LSJZList") or []
        valid = [r for r in rows if r.get("DWJZ")]
        if valid:
            latest = valid[0]
            nav = float(latest["DWJZ"])
            prev_nav = float(valid[1]["DWJZ"]) if len(valid) > 1 else nav
            chg_raw = latest.get("JZZZL")
            if chg_raw not in (None, ""):
                chg_pct = float(chg_raw)
            else:
                chg_pct = ((nav - prev_nav) / prev_nav * 100) if prev_nav > 0 else 0.0
            return {
                "code": code,
                "date": latest["FSRQ"],
                "nav": nav,
                "prevNav": prev_nav,
                "changePct": round(chg_pct, 3),
                "source": "eastmoney_lsjz",
            }
    except Exception:
        pass

    # Fallback: Eastmoney static CDN pingzhongdata
    try:
        url = f"https://fund.eastmoney.com/pingzhongdata/{code}.js"
        txt = _http_get(url, timeout=10.0, retries=0)
        m = re.search(r"Data_netWorthTrend\s*=\s*(\[.*?\]);", txt)
        if m:
            arr = json.loads(m.group(1))
            if arr:
                latest = arr[-1]
                prev = arr[-2] if len(arr) > 1 else latest
                nav = float(latest["y"])
                prev_nav = float(prev["y"])
                dt = datetime.fromtimestamp(latest["x"] / 1000.0, tz=CST).strftime("%Y-%m-%d")
                chg_pct = float(latest.get("equityReturn") or 0.0)
                if chg_pct == 0.0 and prev_nav > 0 and nav != prev_nav:
                    chg_pct = (nav - prev_nav) / prev_nav * 100
                return {
                    "code": code,
                    "date": dt,
                    "nav": nav,
                    "prevNav": prev_nav,
                    "changePct": round(chg_pct, 3),
                    "source": "eastmoney_cdn",
                }
    except Exception:
        pass

    return None


def search_funds(query: str) -> list[dict[str, str]]:
    q = (query or "").strip()
    if not q:
        return []
    url = f"https://fundsuggest.eastmoney.com/FundSearch/api/FundSearchAPI.ashx?m=1&key={urllib.parse.quote(q)}"
    data = json.loads(_http_get(url, timeout=6.0, retries=0))
    out: list[dict[str, str]] = []
    for item in (data.get("Datas") or [])[:10]:
        if item.get("CATEGORY") == 700 or item.get("CATEGORYDESC") == "基金":
            out.append(
                {
                    "code": str(item.get("CODE") or ""),
                    "name": str(item.get("NAME") or ""),
                    "type": str((item.get("FundBaseInfo") or {}).get("FTYPE") or "基金"),
                }
            )
    return out


def fetch_benchmarks(start_date: str = "2026-10-21") -> dict[str, Any]:
    now_ts = time.time()
    cached = _BENCHMARK_CACHE.get(start_date)
    if cached and (now_ts - cached[0]) < BENCHMARK_TTL_SEC:
        return cached[1]

    tencent_fallback_map = {
        "csi300": "sh000300",
        "hstech": "hkHSTECH",
    }
    yahoo_fallback_map = {
        "ndx100": "%5ENDX",
        "csi300": "000300.SS",
        "hstech": "HSTECH.HK",
    }

    def _one(key: str, secid: str, label: str) -> tuple[str, dict[str, Any]]:
        url = (
            f"https://push2his.eastmoney.com/api/qt/stock/kline/get?"
            f"secid={secid}&fields1=f1,f2,f3&fields2=f51,f53&klt=101&fqt=1&end=20500101&lmt=180"
        )
        last_exc: Exception | None = None
        try:
            res = json.loads(_http_get(url, timeout=8.0, retries=1))
            klines = (res.get("data") or {}).get("klines") or []
            series = []
            for row in klines:
                parts = row.split(",")
                if len(parts) >= 2 and parts[0] >= start_date:
                    series.append({"date": parts[0], "close": float(parts[1])})
            if series:
                return key, {"key": key, "name": label, "series": series}
        except Exception as exc:
            last_exc = exc

        tsym = tencent_fallback_map.get(key)
        if tsym:
            try:
                turl = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={tsym},day,,,180,qfq"
                tdata = json.loads(_http_get(turl, timeout=8.0, retries=1)).get("data", {}).get(tsym, {})
                rows = tdata.get("day") or tdata.get("qfqday") or []
                series = [
                    {"date": str(r[0]), "close": float(r[2])}
                    for r in rows
                    if len(r) >= 3 and str(r[0]) >= start_date
                ]
                if series:
                    return key, {"key": key, "name": label, "series": series}
            except Exception as exc2:
                last_exc = exc2

        ysym = yahoo_fallback_map.get(key)
        if ysym:
            try:
                yurl = f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}?range=6mo&interval=1d"
                ydata = json.loads(_http_get(yurl, timeout=8.0, retries=0))["chart"]["result"][0]
                ts_list = ydata.get("timestamp") or []
                closes = ((ydata.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
                series = []
                for ts, cl in zip(ts_list, closes):
                    if cl is None:
                        continue
                    dt_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
                    if dt_str >= start_date:
                        series.append({"date": dt_str, "close": round(float(cl), 2)})
                if series:
                    return key, {"key": key, "name": label, "series": series}
            except Exception as exc3:
                last_exc = exc3

        # Rock-solid fallback: RMB index-tracker fund NAVs on Eastmoney static CDN
        cdn_fund_map = {"csi300": "110020", "hstech": "012348", "ndx100": "016452"}
        fcode = cdn_fund_map.get(key)
        if fcode:
            try:
                curl = f"https://fund.eastmoney.com/pingzhongdata/{fcode}.js"
                txt = _http_get(curl, timeout=10.0, retries=1)
                m = re.search(r"Data_netWorthTrend\s*=\s*(\[.*?\]);", txt)
                if m:
                    arr = json.loads(m.group(1))
                    series = []
                    for pt in arr:
                        dt_str = datetime.fromtimestamp(pt["x"] / 1000.0, tz=CST).strftime("%Y-%m-%d")
                        if dt_str >= start_date and pt.get("y"):
                            series.append({"date": dt_str, "close": float(pt["y"])})
                    if series:
                        return key, {"key": key, "name": label, "series": series}
            except Exception as exc4:
                last_exc = exc4

        return key, {"key": key, "name": label, "series": [], "error": str(last_exc or "empty")}

    payload: dict[str, Any] = {"updatedAt": now_cst().isoformat(timespec="seconds"), "benchmarks": {}}
    with ThreadPoolExecutor(max_workers=3) as ex:
        futs = [ex.submit(_one, k, s, n) for k, s, n in BENCHMARK_DEFS]
        for fut in as_completed(futs):
            k, v = fut.result()
            payload["benchmarks"][k] = v

    _BENCHMARK_CACHE[start_date] = (now_ts, payload)
    return payload


def compute_portfolio_summary(state: dict[str, Any]) -> dict[str, float]:
    market = state.get("market") or {}
    fx_hkd = float(market.get("fxHkdToCny") or 0.8505)
    init_fx_hkd = float(market.get("initialFxHkdToCny") or 0.8505)
    fx_usd = float(market.get("fxUsdToCny") or 7.20)
    init_fx_usd = float(market.get("initialFxUsdToCny") or fx_usd)

    def fx_of(cur: str) -> float:
        if cur == "HKD":
            return fx_hkd
        if cur == "USD":
            return fx_usd
        return 1.0

    def cost_fx_of(h: dict[str, Any]) -> float:
        cur = h.get("currency", "CNY")
        if cur == "CNY":
            return 1.0
        if h.get("avgFxCost"):
            return float(h["avgFxCost"])
        if cur == "HKD":
            return init_fx_hkd
        if cur == "USD":
            return init_fx_usd
        return 1.0

    total_val = total_prin = total_transit = 0.0
    alipay_val = alipay_prin = alipay_transit = 0.0
    hsbc_val = hsbc_prin = 0.0
    day_pnl_cny = 0.0
    fx_pnl_cny = 0.0

    for h in state.get("holdings") or []:
        fx = fx_of(h.get("currency", "CNY"))
        cost_fx = cost_fx_of(h)
        htype = h.get("type", "fund")
        if htype == "stock":
            val_native = float(h.get("shares") or 0) * float(h.get("price") or 0)
            prin_native = float(h.get("shares") or 0) * float(h.get("avgCost") or 0)
            transit_native = 0.0
        elif htype == "cash":
            val_native = float(h.get("marketValue") or 0)
            prin_native = float(h["principal"]) if h.get("principal") is not None else val_native
            transit_native = 0.0
        else:
            val_native = float(h.get("marketValue") or 0)
            prin_native = float(h.get("principal") or 0)
            transit_native = float(h.get("inTransit") or 0)

        val_cny = val_native * fx
        prin_cny = prin_native * cost_fx
        transit_cny = transit_native * fx
        if h.get("currency", "CNY") != "CNY":
            fx_pnl_cny += prin_native * (fx - cost_fx)

        total_val += val_cny
        total_prin += prin_cny
        total_transit += transit_cny
        day_pnl_cny += float(h.get("dayPnlCny") or 0.0)

        if h.get("account") == "alipay":
            alipay_val += val_cny
            alipay_prin += prin_cny
            alipay_transit += transit_cny
        else:
            hsbc_val += val_cny
            hsbc_prin += prin_cny

    prev_base = total_val - total_transit - day_pnl_cny
    day_return_pct = (day_pnl_cny / prev_base * 100.0) if prev_base > 0 else 0.0

    return {
        "totalValueCny": round(total_val, 2),
        "totalPrincipalCny": round(total_prin, 2),
        "totalInTransitCny": round(total_transit, 2),
        "alipayValueCny": round(alipay_val, 2),
        "alipayPrincipalCny": round(alipay_prin, 2),
        "alipayInTransitCny": round(alipay_transit, 2),
        "hsbcValueCny": round(hsbc_val, 2),
        "hsbcPrincipalCny": round(hsbc_prin, 2),
        "dayPnlCny": round(day_pnl_cny, 2),
        "dayReturnPct": round(day_return_pct, 3),
        "fxPnlCny": round(fx_pnl_cny, 2),
    }


def recalculate_twr_snapshots(snapshots: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Recalculate Time-Weighted Return unitNav (base 1.0000) across chronologically sorted snapshots."""
    if not snapshots:
        return []
    ordered = sorted(snapshots, key=lambda s: str(s.get("date") or ""))
    prev: dict[str, Any] | None = None
    for idx, snap in enumerate(ordered):
        val = float(snap.get("totalValueCny") or 0.0)
        prin = float(snap.get("totalPrincipalCny") or 0.0)
        transit = float(snap.get("inTransitCny") or 0.0)
        if idx == 0 or prev is None:
            snap["unitNav"] = 1.0
            snap["netCashFlowCny"] = 0.0
            snap.setdefault("dayPnlCny", round(val - prin, 2))
            snap.setdefault("dayReturnPct", round(((val - prin) / prin * 100.0) if prin > 0 else 0.0, 3))
        else:
            prev_val = float(prev.get("totalValueCny") or 0.0)
            prev_prin = float(prev.get("totalPrincipalCny") or 0.0)
            prev_nav = float(prev.get("unitNav") or 1.0)
            net_cf = round(prin - prev_prin, 2)
            # End-of-Day TWR convention: cash inflows/outflows recorded on day T participate starting day T+1
            denom = prev_val if prev_val > 10.0 else max(prev_val + net_cf, 1.0)
            period_pnl = round(val - prev_val - net_cf, 2)
            period_ret = period_pnl / denom if denom > 0 else 0.0
            snap["netCashFlowCny"] = net_cf
            snap["unitNav"] = round(max(0.01, prev_nav * (1.0 + period_ret)), 6)
            snap["dayPnlCny"] = period_pnl
            snap["dayReturnPct"] = round(period_ret * 100.0, 3)
        prev = snap
    return ordered


def refresh_state_with_live_market(
    state: dict[str, Any],
    record_snapshot: bool = False,
    snapshot_note: str | None = None,
    snapshot_source: str = "auto",
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fetch live quotes, FX, and official/estimated fund NAVs and update state in-place."""
    market = state.setdefault("market", {})
    holdings = state.get("holdings") or []

    # 1. Collect symbols for one batched Tencent request
    tencent_syms = ["whHKDCNY", "whUSDCNY"]
    stock_sym_map: dict[str, str] = {}
    proxy_sym_map: dict[str, str] = {}
    fund_items: list[dict[str, Any]] = []

    for h in holdings:
        htype = h.get("type", "fund")
        if htype == "stock":
            sym = normalize_tencent_symbol(h.get("ticker"), h.get("currency", "HKD"))
            if sym:
                stock_sym_map[h["id"]] = sym
                tencent_syms.append(sym)
        elif htype == "fund" and h.get("fundCode"):
            fund_items.append(h)
            psym = normalize_tencent_symbol(h.get("proxyTicker"), "CNY")
            if psym:
                proxy_sym_map[h["id"]] = psym
                tencent_syms.append(psym)

    # 2. Fetch Tencent quotes + all fund NAVs concurrently
    t_quotes: dict[str, dict[str, Any]] = {}
    fund_navs: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=10) as ex:
        fut_tencent = ex.submit(fetch_tencent_quotes, tencent_syms)
        fut_funds = {ex.submit(fetch_fund_latest_nav, h["fundCode"]): h["id"] for h in fund_items}

        try:
            t_quotes = fut_tencent.result(timeout=12)
        except Exception as exc:
            errors.append(f"行情接口异常: {exc}")

        for fut, hid in fut_funds.items():
            try:
                res = fut.result(timeout=14)
                if res:
                    fund_navs[hid] = res
                else:
                    errors.append(f"基金 {hid} 净值获取为空")
            except Exception as exc:
                errors.append(f"基金 {hid} 净值异常: {exc}")

    # 3. Update FX
    old_fx_hkd = float(market.get("fxHkdToCny") or 0.8505)
    fx_hkd_q = t_quotes.get("whHKDCNY")
    if fx_hkd_q and fx_hkd_q.get("price", 0) > 0:
        market["fxHkdToCny"] = round(float(fx_hkd_q["price"]), 4)
        market["prevFxHkdToCny"] = round(float(fx_hkd_q.get("prevClose") or old_fx_hkd), 4)
        market["fxChangePct"] = round(float(fx_hkd_q.get("changePct") or 0.0), 3)
        market["fxUpdatedAt"] = fx_hkd_q.get("quoteTime") or now_cst().strftime("%Y-%m-%d %H:%M:%S")
    else:
        fb = fetch_fx_fallback("HKD", "CNY")
        if fb and fb > 0:
            market["prevFxHkdToCny"] = old_fx_hkd
            market["fxHkdToCny"] = round(fb, 4)
            market["fxUpdatedAt"] = now_cst().strftime("%Y-%m-%d %H:%M:%S")

    fx_usd_q = t_quotes.get("whUSDCNY")
    if fx_usd_q and fx_usd_q.get("price", 0) > 0:
        market["fxUsdToCny"] = round(float(fx_usd_q["price"]), 4)

    fx_hkd = float(market.get("fxHkdToCny") or 0.8505)
    prev_fx_hkd = float(market.get("prevFxHkdToCny") or fx_hkd)
    fx_usd = float(market.get("fxUsdToCny") or 7.20)

    updated_count = 0
    estimate_count = 0
    official_count = 0

    # 4. Update each holding
    for h in holdings:
        hid = h["id"]
        htype = h.get("type", "fund")
        cur = h.get("currency", "CNY")
        fx = fx_hkd if cur == "HKD" else (fx_usd if cur == "USD" else 1.0)
        prev_fx = prev_fx_hkd if cur == "HKD" else fx

        if htype == "stock":
            sym = stock_sym_map.get(hid)
            q = t_quotes.get(sym) if sym else None
            if q and q.get("price", 0) > 0:
                price = float(q["price"])
                prev_close = float(q.get("prevClose") or price)
                shares = float(h.get("shares") or 0)
                h["price"] = round(price, 3)
                h["prevClose"] = round(prev_close, 3)
                h["dayChangePct"] = round(float(q.get("changePct") or 0.0), 2)
                h["quoteDate"] = q.get("quoteDate") or today_cst_str()
                h["quoteTime"] = q.get("quoteTime") or ""
                h["priceSource"] = "live"
                # Total CNY daily P&L includes price change + FX move
                h["dayPnlCny"] = round(shares * (price * fx - prev_close * prev_fx), 2)
                updated_count += 1

        elif htype == "cash":
            val_native = float(h.get("marketValue") or 0)
            h["dayChangePct"] = round(((fx - prev_fx) / prev_fx * 100.0) if prev_fx > 0 else 0.0, 2)
            h["dayPnlCny"] = round(val_native * (fx - prev_fx), 2)

        elif htype == "fund":
            nav_info = fund_navs.get(hid)
            if not nav_info:
                continue
            official_nav = float(nav_info["nav"])
            prev_nav = float(nav_info["prevNav"])
            nav_date = str(nav_info["date"])
            official_chg = float(nav_info["changePct"])

            h["nav"] = official_nav
            h["prevNav"] = prev_nav
            h["navDate"] = nav_date
            h["officialChangePct"] = round(official_chg, 2)

            # Check if tracked ETF / index has newer intraday quote than official NAV date
            psym = proxy_sym_map.get(hid)
            pq = t_quotes.get(psym) if psym else None
            use_estimate = False
            effective_nav = official_nav
            eff_chg = official_chg
            base_nav_for_day_pnl = prev_nav

            if pq and pq.get("quoteDate") and pq["quoteDate"] > nav_date:
                # Feeder fund typically tracks ~95% of ETF/index move
                ratio = float(h.get("proxyRatio") or 0.95)
                est_pct = round(float(pq.get("changePct") or 0.0) * ratio, 2)
                est_nav = round(official_nav * (1.0 + est_pct / 100.0), 4)
                use_estimate = True
                effective_nav = est_nav
                eff_chg = est_pct
                base_nav_for_day_pnl = official_nav
                h["estNav"] = est_nav
                h["estPct"] = est_pct
                h["estTime"] = pq.get("quoteTime") or ""
                h["quoteDate"] = pq["quoteDate"]
                h["priceSource"] = "estimate"
                estimate_count += 1
            else:
                h["estNav"] = None
                h["estPct"] = None
                h["estTime"] = ""
                h["quoteDate"] = nav_date
                h["priceSource"] = "official"
                official_count += 1
                # If official NAV belongs to a prior date (e.g. QDII T-1), do not double-count prior day's move as today's P&L
                if nav_date < today_cst_str():
                    eff_chg = 0.0
                    base_nav_for_day_pnl = official_nav

            h["dayChangePct"] = round(eff_chg, 2)
            shares = float(h.get("shares") or 0.0)
            in_transit = float(h.get("inTransit") or 0.0)

            if shares > 0 and h.get("autoNav", True):
                confirmed_val = shares * effective_nav
                prev_confirmed_val = shares * base_nav_for_day_pnl
                h["marketValue"] = round(confirmed_val + in_transit, 2)
                h["dayPnlCny"] = round((confirmed_val - prev_confirmed_val) * fx, 2)
            else:
                confirmed_val = max(0.0, float(h.get("marketValue") or 0.0) - in_transit)
                h["dayPnlCny"] = round(confirmed_val * (eff_chg / 100.0) / (1.0 + eff_chg / 100.0) * fx, 2)

            updated_count += 1

    # 5. Update market sync metadata
    ts_str = now_cst().isoformat(timespec="seconds")
    market["lastSyncAt"] = ts_str
    market["syncMode"] = "estimate" if estimate_count > 0 else "official"
    market["syncStatus"] = "ok" if not errors else "partial"
    state["updatedAt"] = ts_str

    summary = compute_portfolio_summary(state)

    # 6. Optionally record/upsert today's snapshot
    if record_snapshot:
        today = today_cst_str()
        snaps = state.setdefault("snapshots", [])
        existing = next((s for s in snaps if s.get("date") == today), None)
        note_text = snapshot_note
        if not note_text:
            mode_label = "盘中实时估值" if estimate_count > 0 else "官方净值确认"
            note_text = f"自动同步 ({mode_label}) · 百度 {next((h.get('price') for h in holdings if h.get('type') == 'stock'), '-')} HKD · 汇率 {fx_hkd:.4f}"

        snap_obj = {
            "date": today,
            "totalValueCny": summary["totalValueCny"],
            "totalPrincipalCny": summary["totalPrincipalCny"],
            "inTransitCny": summary["totalInTransitCny"],
            "alipayValueCny": summary["alipayValueCny"],
            "alipayPrincipalCny": summary["alipayPrincipalCny"],
            "hsbcValueCny": summary["hsbcValueCny"],
            "dayPnlCny": summary["dayPnlCny"],
            "dayReturnPct": summary["dayReturnPct"],
            "fxHkdToCny": fx_hkd,
            "source": snapshot_source,
            "note": note_text,
        }
        if existing:
            # Preserve custom manual note if automatic refresh runs on a day with manual note
            if snapshot_source == "auto" and existing.get("source") == "manual" and existing.get("note"):
                snap_obj["note"] = existing["note"]
                snap_obj["source"] = "manual"
            existing.update(snap_obj)
        else:
            snaps.append(snap_obj)
        state["snapshots"] = recalculate_twr_snapshots(snaps)

    report = {
        "syncedAt": ts_str,
        "updatedHoldings": updated_count,
        "estimateFunds": estimate_count,
        "officialFunds": official_count,
        "fxHkdToCny": fx_hkd,
        "summary": summary,
        "errors": errors,
    }
    return state, report
