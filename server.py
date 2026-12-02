#!/usr/bin/env python3
"""Full-stack server for Portfolio Ledger v3:
- Serves frontend static files cleanly (UTF-8, noindex, no directory listing)
- Persists portfolio state atomically to data/portfolio-data.js (+ rolling daily backups)
- Provides live market refresh (stocks, ETFs, mutual fund NAVs, FX) & benchmark curves
- Runs an automatic background scheduler for intraday refreshes & daily evening snapshots (UTC+8)
- Supports optional password lock via HttpOnly HMAC-signed session cookies
"""

from __future__ import annotations

import http.cookies
import http.server
import json
import mimetypes
import os
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT_DIR))

from backend import market_service, store  # noqa: E402

HOST = os.environ.get("PORTFOLIO_HOST", "127.0.0.1")
PORT = int(os.environ.get("PORTFOLIO_PORT", "8080"))
COOKIE_NAME = "pl_session"
CST = timezone(timedelta(hours=8))

UTF8_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".mjs": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml; charset=utf-8",
    ".png": "image/png",
    ".ico": "image/x-icon",
}

ALLOWED_STATIC_PREFIXES = ("/assets/",)
ALLOWED_STATIC_EXACT = ("/", "/index.html", "/data/portfolio-data.js", "/data/benchmarks-data.js")

LOG_FILE_PATH = ROOT_DIR / "data" / "logs" / "daily_update.log"

_REFRESH_LOCK = threading.Lock()
_SCHEDULER_STATE: dict[str, Any] = {
    "enabled": True,
    "startedAt": datetime.now(CST).isoformat(timespec="seconds"),
    "lastRunAt": None,
    "lastRunType": None,
    "lastResult": None,
    "dailySnapshotSlots": ["09:05", "15:05", "21:30", "22:45"],
    "intradayIntervalMin": 15,
    "completedSlots": {},
}


def _append_job_log(kind: str, report: dict[str, Any] | None = None, err: str | None = None) -> None:
    try:
        LOG_FILE_PATH.parent.mkdir(parents=True, exist_ok=True)
        ts = datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S CST")
        if err:
            line = f"[{ts}] [{kind}] ERROR: {err}\n"
        else:
            s = (report or {}).get("summary") or {}
            line = (
                f"[{ts}] [{kind}] OK total=¥{s.get('totalValueCny')} "
                f"dayPnl={s.get('dayPnlCny')} ({s.get('dayReturnPct')}%) "
                f"fx={(report or {}).get('fxHkdToCny')} updated={(report or {}).get('updatedHoldings')}\n"
            )
        with LOG_FILE_PATH.open("a", encoding="utf-8") as fh:
            fh.write(line)
    except Exception:
        pass


def _read_recent_job_logs(limit: int = 8) -> list[str]:
    if not LOG_FILE_PATH.exists():
        return []
    try:
        lines = [ln.strip() for ln in LOG_FILE_PATH.read_text(encoding="utf-8").splitlines() if ln.strip() and not ln.startswith("===")]
        return lines[-limit:][::-1]
    except Exception:
        return []

LOGIN_PAGE_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>访问验证 · 个人资产总览</title>
  <style>
    :root { --bg:#f6f5f1; --surface:#fff; --ink:#12151c; --muted:#687082; --border:rgba(17,20,28,.12); --brand:#161922; --err:#c83e37; }
    * { box-sizing:border-box; margin:0; padding:0; }
    body { min-height:100vh; display:flex; align-items:center; justify-content:center; background:var(--bg); color:var(--ink);
           font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","PingFang SC",sans-serif; padding:20px; }
    .box { width:100%; max-width:380px; background:var(--surface); border:1px solid var(--border); border-radius:18px;
           padding:32px 28px; box-shadow:0 16px 40px -20px rgba(17,20,28,.18); }
    .mark { width:38px; height:38px; border-radius:10px; background:var(--brand); color:#fff; display:flex;
            align-items:center; justify-content:center; margin-bottom:18px; }
    h1 { font-size:19px; font-weight:600; letter-spacing:-.02em; }
    p { font-size:13px; color:var(--muted); margin-top:6px; line-height:1.5; }
    form { margin-top:22px; display:flex; flex-direction:column; gap:12px; }
    input { width:100%; height:42px; padding:0 13px; border:1px solid var(--border); border-radius:10px;
            font-size:14px; outline:none; background:#f8f7f3; }
    input:focus { border-color:var(--ink); background:#fff; }
    button { height:42px; border:none; border-radius:10px; background:var(--brand); color:#fff; font-size:14px;
             font-weight:600; cursor:pointer; }
    button:hover { opacity:.92; }
    .err { color:var(--err); font-size:12.5px; min-height:18px; }
  </style>
</head>
<body>
  <div class="box">
    <div class="mark">
      <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
        <rect x="3" y="11" width="18" height="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/>
      </svg>
    </div>
    <h1>资产仓位档案 · 私密访问</h1>
    <p>已开启访问密码保护，请输入密码以查看个人持仓与复盘数据。</p>
    <form id="f">
      <input id="pw" type="password" placeholder="输入访问密码" autocomplete="current-password" autofocus required />
      <button type="submit">进入看板</button>
      <div class="err" id="err"></div>
    </form>
  </div>
  <script>
    document.getElementById('f').addEventListener('submit', async e => {
      e.preventDefault();
      const err = document.getElementById('err');
      err.textContent = '';
      const res = await fetch('/api/auth/login', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ password: document.getElementById('pw').value })
      });
      if (res.ok) { location.reload(); }
      else { const d = await res.json().catch(()=>({})); err.textContent = d.error || '密码不正确'; }
    });
  </script>
</body>
</html>
"""


def _next_scheduled_slot_cst(now: datetime) -> str:
    slots = _SCHEDULER_STATE["dailySnapshotSlots"]
    hhmm = now.strftime("%H:%M")
    if now.weekday() < 5:
        for s in slots:
            if s > hhmm:
                return f"今日 {s} (UTC+8)"
    # Next weekday 09:05
    days_ahead = 1
    while (now + timedelta(days=days_ahead)).weekday() >= 5:
        days_ahead += 1
    nxt = (now + timedelta(days=days_ahead)).strftime("%m-%d")
    return f"{nxt} {slots[0]} (UTC+8)"


def run_market_refresh(
    record_snapshot: bool = False,
    snapshot_note: str | None = None,
    snapshot_source: str = "auto",
) -> dict[str, Any]:
    with _REFRESH_LOCK:
        state = store.load_state()
        updated, report = market_service.refresh_state_with_live_market(
            state,
            record_snapshot=record_snapshot,
            snapshot_note=snapshot_note,
            snapshot_source=snapshot_source,
        )
        store.save_state(updated, create_backup=record_snapshot)
        return {"state": updated, "report": report}


def _scheduler_loop() -> None:
    """Background daemon: startup catch-up, intraday 15-min quote updates & daily snapshots."""
    last_intraday_ts = 0.0
    did_startup_check = False
    while True:
        try:
            now = datetime.now(CST)
            weekday = now.weekday()  # 0=Mon..6=Sun
            today = now.strftime("%Y-%m-%d")
            hhmm = now.strftime("%H:%M")

            auto_enabled = True
            cur_state: dict[str, Any] = {}
            try:
                cur_state = store.load_state()
                auto_enabled = (cur_state.get("market") or {}).get("autoSyncEnabled", True) is not False
            except Exception:
                pass

            _SCHEDULER_STATE["enabled"] = auto_enabled

            # 0. Startup / wakeup catch-up if today's snapshot is missing or data is stale (>15m)
            if not did_startup_check:
                did_startup_check = True
                if auto_enabled:
                    has_today = any(s.get("date") == today for s in (cur_state.get("snapshots") or []))
                    last_sync_str = (cur_state.get("market") or {}).get("lastSyncAt") or ""
                    stale = True
                    if last_sync_str:
                        try:
                            last_dt = datetime.fromisoformat(last_sync_str)
                            stale = (now - last_dt).total_seconds() > 900
                        except Exception:
                            stale = True
                    if (weekday < 5 and not has_today) or stale:
                        res = run_market_refresh(record_snapshot=(weekday < 5), snapshot_source="auto")
                        _SCHEDULER_STATE["lastRunAt"] = now.isoformat(timespec="seconds")
                        _SCHEDULER_STATE["lastRunType"] = "startup_catchup"
                        _SCHEDULER_STATE["lastResult"] = {
                            "updatedHoldings": res["report"]["updatedHoldings"],
                            "totalValueCny": res["report"]["summary"]["totalValueCny"],
                            "errors": res["report"]["errors"],
                        }
                        store.save_scheduler_status(_SCHEDULER_STATE)
                        _append_job_log("startup_catchup", res["report"])
                        last_intraday_ts = time.time()

            if auto_enabled and weekday < 5:
                done_today = _SCHEDULER_STATE["completedSlots"].setdefault(today, [])
                for old_d in list(_SCHEDULER_STATE["completedSlots"].keys()):
                    if old_d < (now - timedelta(days=5)).strftime("%Y-%m-%d"):
                        _SCHEDULER_STATE["completedSlots"].pop(old_d, None)

                # 1. Check daily official snapshot slots (trigger within 10-min window after slot time)
                triggered_slot = None
                for slot in _SCHEDULER_STATE["dailySnapshotSlots"]:
                    if slot in done_today:
                        continue
                    sh, sm = map(int, slot.split(":"))
                    slot_dt = now.replace(hour=sh, minute=sm, second=0, microsecond=0)
                    delta_sec = (now - slot_dt).total_seconds()
                    if 0 <= delta_sec <= 600:
                        triggered_slot = slot
                        break

                if triggered_slot:
                    res = run_market_refresh(record_snapshot=True, snapshot_source="auto")
                    done_today.append(triggered_slot)
                    _SCHEDULER_STATE["lastRunAt"] = now.isoformat(timespec="seconds")
                    _SCHEDULER_STATE["lastRunType"] = f"daily_snapshot_{triggered_slot}"
                    _SCHEDULER_STATE["lastResult"] = {
                        "updatedHoldings": res["report"]["updatedHoldings"],
                        "totalValueCny": res["report"]["summary"]["totalValueCny"],
                        "errors": res["report"]["errors"],
                    }
                    store.save_scheduler_status(_SCHEDULER_STATE)
                    _append_job_log(f"daily_{triggered_slot}", res["report"])
                    last_intraday_ts = time.time()

                # 2. Intraday live refresh every 15 min during A-share/HK trading hours (09:30-16:15 CST)
                elif "09:30" <= hhmm <= "16:15":
                    interval = int(_SCHEDULER_STATE.get("intradayIntervalMin", 15)) * 60
                    if time.time() - last_intraday_ts >= interval:
                        res = run_market_refresh(record_snapshot=False, snapshot_source="auto")
                        _SCHEDULER_STATE["lastRunAt"] = now.isoformat(timespec="seconds")
                        _SCHEDULER_STATE["lastRunType"] = "intraday_refresh"
                        _SCHEDULER_STATE["lastResult"] = {
                            "updatedHoldings": res["report"]["updatedHoldings"],
                            "totalValueCny": res["report"]["summary"]["totalValueCny"],
                            "errors": res["report"]["errors"],
                        }
                        store.save_scheduler_status(_SCHEDULER_STATE)
                        _append_job_log("intraday_15m", res["report"])
                        last_intraday_ts = time.time()
        except Exception as exc:
            _SCHEDULER_STATE["lastError"] = f"{datetime.now(CST).isoformat(timespec='seconds')}: {exc}"
            _append_job_log("scheduler", err=str(exc))

        time.sleep(30)


class PortfolioHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        ts = datetime.now(CST).strftime("%H:%M:%S")
        print(f"[{ts}] {self.address_string()} {fmt % args}", flush=True)

    def _get_session_token(self) -> str | None:
        raw = self.headers.get("Cookie")
        if not raw:
            return None
        jar = http.cookies.SimpleCookie()
        try:
            jar.load(raw)
        except Exception:
            return None
        morsel = jar.get(COOKIE_NAME)
        return morsel.value if morsel else None

    def _is_authenticated(self) -> bool:
        return store.verify_session_token(self._get_session_token())

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 5 * 1024 * 1024:
            raise ValueError("Payload too large")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def _send_bytes(
        self,
        status: int,
        body: bytes,
        content_type: str,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Robots-Tag", "noindex, nofollow")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: int, obj: Any, extra_headers: dict[str, str] | None = None) -> None:
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, data, "application/json; charset=utf-8", extra_headers)

    def do_HEAD(self) -> None:
        self.do_GET()

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        # Public health & auth status
        if path == "/api/health":
            self._send_json(200, {"ok": True, "time": datetime.now(CST).isoformat(timespec="seconds")})
            return

        if path == "/api/auth/status":
            self._send_json(
                200,
                {
                    "authEnabled": store.is_auth_enabled(),
                    "authenticated": self._is_authenticated(),
                },
            )
            return

        # Gate everything else when password auth is enabled
        if not self._is_authenticated():
            if path.startswith("/api/") or path == "/data/portfolio-data.js":
                self._send_json(401, {"error": "请先输入访问密码登录"})
                return
            if path in ("/", "/index.html"):
                self._send_bytes(200, LOGIN_PAGE_HTML.encode("utf-8"), "text/html; charset=utf-8")
                return

        # API routes
        if path == "/api/state":
            try:
                st = store.load_state()
                self._send_json(200, st)
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return

        if path == "/api/benchmarks":
            start = (qs.get("from") or ["2026-10-21"])[0]
            try:
                data = market_service.fetch_benchmarks(start_date=start)
                self._send_json(200, data)
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return

        if path == "/api/funds/search":
            q = (qs.get("q") or [""])[0]
            try:
                items = market_service.search_funds(q)
                self._send_json(200, {"results": items})
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return

        if path == "/api/scheduler/status":
            now = datetime.now(CST)
            import subprocess
            cron_active = False
            try:
                out = subprocess.check_output(["crontab", "-l"], stderr=subprocess.DEVNULL, text=True, timeout=2)
                cron_active = "run_daily_cron.sh" in out
            except Exception:
                cron_active = False
            self._send_json(
                200,
                {
                    "enabled": _SCHEDULER_STATE["enabled"],
                    "serverTimeCst": now.strftime("%Y-%m-%d %H:%M:%S"),
                    "startedAt": _SCHEDULER_STATE["startedAt"],
                    "lastRunAt": _SCHEDULER_STATE["lastRunAt"],
                    "lastRunType": _SCHEDULER_STATE["lastRunType"],
                    "lastResult": _SCHEDULER_STATE["lastResult"],
                    "dailySnapshotSlots": _SCHEDULER_STATE["dailySnapshotSlots"],
                    "intradayIntervalMin": _SCHEDULER_STATE["intradayIntervalMin"],
                    "nextSnapshotSlot": _next_scheduled_slot_cst(now),
                    "authEnabled": store.is_auth_enabled(),
                    "cronConfigured": cron_active,
                    "recentLogs": _read_recent_job_logs(8),
                },
            )
            return

        # Static file allowlist (strictly blocks backend/, scripts/, backups/, .auth.json)
        if path == "/":
            rel = "index.html"
        elif path in ALLOWED_STATIC_EXACT or any(path.startswith(p) for p in ALLOWED_STATIC_PREFIXES):
            rel = path.lstrip("/")
        else:
            self._send_bytes(404, b"Not Found", "text/plain; charset=utf-8")
            return

        target = (ROOT_DIR / rel).resolve()
        try:
            target.relative_to(ROOT_DIR)
        except ValueError:
            self._send_bytes(403, b"Forbidden", "text/plain; charset=utf-8")
            return

        if not target.is_file():
            self._send_bytes(404, b"Not Found", "text/plain; charset=utf-8")
            return

        ext = target.suffix.lower()
        ctype = UTF8_TYPES.get(ext) or mimetypes.guess_type(str(target))[0] or "application/octet-stream"
        self._send_bytes(200, target.read_bytes(), ctype)

    def do_PUT(self) -> None:
        self.do_POST()

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/api/auth/login":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json(400, {"error": "无效请求"})
                return
            pw = str(body.get("password") or "")
            if store.verify_password(pw):
                token = store.create_session_token()
                cookie = f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={86400*30}"
                self._send_json(200, {"ok": True}, {"Set-Cookie": cookie})
            else:
                self._send_json(401, {"error": "访问密码不正确"})
            return

        if path == "/api/auth/logout":
            cookie = f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
            self._send_json(200, {"ok": True}, {"Set-Cookie": cookie})
            return

        if not self._is_authenticated():
            self._send_json(401, {"error": "未授权，请先登录"})
            return

        if path == "/api/auth/password":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json(400, {"error": "无效请求"})
                return
            current_pw = str(body.get("currentPassword") or "")
            new_pw = str(body.get("newPassword") or "").strip()
            if store.is_auth_enabled() and not store.verify_password(current_pw):
                self._send_json(403, {"error": "当前密码不正确"})
                return
            enabled = store.set_password(new_pw or None)
            extra = {}
            if enabled:
                token = store.create_session_token()
                extra["Set-Cookie"] = f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={86400*30}"
            self._send_json(200, {"ok": True, "authEnabled": enabled}, extra)
            return

        if path == "/api/state":
            try:
                payload = self._read_json_body()
                if not isinstance(payload.get("holdings"), list):
                    self._send_json(400, {"error": "缺少有效的 holdings 字段"})
                    return
                if isinstance(payload.get("snapshots"), list):
                    payload["snapshots"] = market_service.recalculate_twr_snapshots(payload["snapshots"])
                saved = store.save_state(payload, create_backup=True)
                self._send_json(200, {"ok": True, "updatedAt": saved.get("updatedAt"), "state": saved})
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return

        if path == "/api/market/refresh":
            try:
                body = self._read_json_body()
            except Exception:
                body = {}
            record_snap = bool(body.get("recordSnapshot", False))
            note = body.get("note")
            source = str(body.get("source") or ("manual" if record_snap and note else "auto"))
            try:
                res = run_market_refresh(
                    record_snapshot=record_snap,
                    snapshot_note=note,
                    snapshot_source=source,
                )
                self._send_json(200, {"ok": True, "state": res["state"], "report": res["report"]})
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            return

        self._send_json(404, {"error": "API endpoint not found"})


class ReusableThreadingHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def main() -> None:
    sched = threading.Thread(target=_scheduler_loop, name="portfolio-scheduler", daemon=True)
    sched.start()
    server = ReusableThreadingHTTPServer((HOST, PORT), PortfolioHandler)
    print(f"Portfolio Ledger v3 server listening on http://{HOST}:{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
