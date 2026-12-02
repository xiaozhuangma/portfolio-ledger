#!/usr/bin/env python3
"""Atomic persistence for data/portfolio-data.js, rolling backups, and optional password auth."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

CST = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_JS_PATH = BASE_DIR / "data" / "portfolio-data.js"
BACKUP_DIR = BASE_DIR / "data" / "backups"
AUTH_PATH = BASE_DIR / "data" / ".auth.json"
SCHEDULER_LOG_PATH = BASE_DIR / "data" / ".scheduler.json"

_LOCK = threading.RLock()


def _now_cst() -> datetime:
    return datetime.now(CST)


def _strip_js_comments_and_trailing_commas(js_obj_text: str) -> str:
    """Convert JS object literal (with comments & unquoted keys) to valid JSON if needed."""
    # Fast path: already valid JSON
    try:
        json.loads(js_obj_text)
        return js_obj_text
    except json.JSONDecodeError:
        pass

    # Remove single-line and multi-line comments while preserving strings
    out: list[str] = []
    i = 0
    n = len(js_obj_text)
    in_str = False
    quote = ""
    while i < n:
        ch = js_obj_text[i]
        if in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(js_obj_text[i + 1])
                i += 2
                continue
            if ch == quote:
                in_str = False
            i += 1
            continue
        if ch in ('"', "'"):
            in_str = True
            quote = ch
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and js_obj_text[i + 1] == "/":
            while i < n and js_obj_text[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and js_obj_text[i + 1] == "*":
            i += 2
            while i + 1 < n and not (js_obj_text[i] == "*" and js_obj_text[i + 1] == "/"):
                i += 1
            i += 2
            continue
        out.append(ch)
        i += 1

    cleaned = "".join(out)
    # Quote unquoted object keys: { foo: -> { "foo":
    cleaned = re.sub(r'([{,]\s*)([A-Za-z_$][A-Za-z0-9_$]*)(\s*:)', r'\1"\2"\3', cleaned)
    # Remove trailing commas
    cleaned = re.sub(r",(\s*[}\]])", r"\1", cleaned)
    return cleaned


def load_state() -> dict[str, Any]:
    with _LOCK:
        if not DATA_JS_PATH.exists():
            raise FileNotFoundError(f"Missing {DATA_JS_PATH}")
        raw = DATA_JS_PATH.read_text(encoding="utf-8")
        m = re.search(r"window\.PORTFOLIO_DATA\s*=\s*(\{[\s\S]*\})\s*;?\s*$", raw)
        if not m:
            raise ValueError("Unable to parse window.PORTFOLIO_DATA from data/portfolio-data.js")
        json_text = _strip_js_comments_and_trailing_commas(m.group(1))
        return json.loads(json_text)


def format_portfolio_js(data: dict[str, Any]) -> str:
    now_str = _now_cst().strftime("%Y-%m-%d %H:%M:%S")
    body = json.dumps(data, ensure_ascii=False, indent=2)
    return (
        "/**\n"
        " * ============================================================\n"
        " *  个人投资仓位数据文件 (Portfolio Data Source v3)\n"
        " * ============================================================\n"
        f" *  最后同步时间：{now_str} (UTC+8)\n"
        " *  说明：此文件同时供服务端自动持久化与离线 file:// 双击打开使用。\n"
        " * ============================================================\n"
        " */\n\n"
        f"window.PORTFOLIO_DATA = {body};\n"
    )


def save_state(data: dict[str, Any], create_backup: bool = False) -> dict[str, Any]:
    with _LOCK:
        data["version"] = max(3, int(data.get("version") or 3))
        data["updatedAt"] = _now_cst().isoformat(timespec="seconds")
        DATA_JS_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = DATA_JS_PATH.with_suffix(".js.tmp")
        tmp_path.write_text(format_portfolio_js(data), encoding="utf-8")
        os.replace(tmp_path, DATA_JS_PATH)

        if create_backup:
            BACKUP_DIR.mkdir(parents=True, exist_ok=True)
            day_tag = _now_cst().strftime("%Y-%m-%d")
            bpath = BACKUP_DIR / f"portfolio-{day_tag}.json"
            bpath.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
            # Keep last 60 daily backups
            files = sorted(BACKUP_DIR.glob("portfolio-*.json"))
            for old in files[:-60]:
                try:
                    old.unlink()
                except OSError:
                    pass
        return data


# -------------------- Optional Password Auth --------------------

def _load_auth_config() -> dict[str, Any]:
    with _LOCK:
        if not AUTH_PATH.exists():
            return {"enabled": False, "secret": secrets.token_hex(32)}
        try:
            cfg = json.loads(AUTH_PATH.read_text(encoding="utf-8"))
            if "secret" not in cfg:
                cfg["secret"] = secrets.token_hex(32)
            return cfg
        except Exception:
            return {"enabled": False, "secret": secrets.token_hex(32)}


def _save_auth_config(cfg: dict[str, Any]) -> None:
    with _LOCK:
        AUTH_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = AUTH_PATH.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, AUTH_PATH)


def is_auth_enabled() -> bool:
    return bool(_load_auth_config().get("enabled", False))


def set_password(new_password: str | None) -> bool:
    """Enable password protection with new_password, or disable if empty/None."""
    cfg = _load_auth_config()
    if not new_password:
        cfg["enabled"] = False
        cfg.pop("salt", None)
        cfg.pop("hash", None)
        cfg["secret"] = secrets.token_hex(32)
        _save_auth_config(cfg)
        return False

    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", new_password.encode("utf-8"), salt.encode("utf-8"), 120000).hex()
    cfg["enabled"] = True
    cfg["salt"] = salt
    cfg["hash"] = dk
    cfg["secret"] = secrets.token_hex(32)
    cfg["updatedAt"] = _now_cst().isoformat(timespec="seconds")
    _save_auth_config(cfg)
    return True


def verify_password(password: str) -> bool:
    cfg = _load_auth_config()
    if not cfg.get("enabled"):
        return True
    salt = cfg.get("salt") or ""
    expected = cfg.get("hash") or ""
    dk = hashlib.pbkdf2_hmac("sha256", (password or "").encode("utf-8"), salt.encode("utf-8"), 120000).hex()
    return hmac.compare_digest(dk, expected)


def create_session_token(ttl_seconds: int = 86400 * 30) -> str:
    cfg = _load_auth_config()
    exp = int(time.time()) + ttl_seconds
    nonce = secrets.token_hex(8)
    payload = f"{exp}.{nonce}"
    sig = hmac.new(cfg["secret"].encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}"


def verify_session_token(token: str | None) -> bool:
    cfg = _load_auth_config()
    if not cfg.get("enabled"):
        return True
    if not token:
        return False
    parts = token.split(".")
    if len(parts) != 3:
        return False
    exp_s, nonce, sig = parts
    try:
        exp = int(exp_s)
    except ValueError:
        return False
    if exp < int(time.time()):
        return False
    payload = f"{exp_s}.{nonce}"
    expected = hmac.new(cfg["secret"].encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, expected)


def save_scheduler_status(info: dict[str, Any]) -> None:
    with _LOCK:
        SCHEDULER_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        SCHEDULER_LOG_PATH.write_text(json.dumps(info, ensure_ascii=False, indent=2), encoding="utf-8")


def load_scheduler_status() -> dict[str, Any]:
    with _LOCK:
        if not SCHEDULER_LOG_PATH.exists():
            return {}
        try:
            return json.loads(SCHEDULER_LOG_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
