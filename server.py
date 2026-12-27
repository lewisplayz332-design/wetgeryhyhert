# language: Python, file: server.py, target: Python 3.10+, Render
# BINAYAK IG Panel — form-encoded broadcast/rename, JSON create/upload.

import asyncio, collections, json, os, random, time, uuid
from typing import Optional
import httpx
from fastapi import FastAPI, HTTPException, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

app = FastAPI(title="BINAYAK IG Panel")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

ACCOUNTS: dict = {}
PROXIES: dict = {}
GC_GLOBAL = {"url": ""}
UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

BASE_DELAY_RENAME = 90
JITTER_RENAME = 25
BASE_DELAY_DM = 180
JITTER_DM = 40
GCPFP_INTERVAL = 60
PHOTO_SENDER_INTERVAL = 180
PHOTO_SENDER_JITTER = 40
MIN_GAP = 45
MAX_OPS_PER_MIN = 20
COOLDOWN_ON_429 = 90
COOLDOWN_ON_401 = 180
MIN_INTER_OP_GAP = 4.0

LOOPS: dict = {}
HANDLERS: dict = {}
LOOP_CFG: dict = {}
STATS: dict = {}
RATE_BUCKETS: dict = {}
ACCOUNT_GATES: dict = {}
LAST_FIRE: dict = {}
THROTTLE_STREAK: dict = {}
PROXY_POOLS: dict = {}
PROXY_ROTATE_IDX: dict = {}
RECOVER_ATTEMPTS: dict = {}
RECOVERED_COUNT: dict = {}

LOG_RING = collections.deque(maxlen=600)
LOG_SUBSCRIBERS: list = []

IG_UA = ("Instagram 269.0.0.18.75 Android (28/9; 420dpi; 1080x2244; samsung; SM-G973F; "
         "beyond1; exynos9820; en_US; 314665256; d4e5c2f9e0f1a2b3c4d5e6f7a8b9c0d1)")
IG_APP_ID = "1217981644879628"
IG_AJAX = "1014579678916809"

GCNC_EMOJIS = ["😈","💀","🔥","🥀","⚡","🖤","👿","💣","☠️","🩸","🥶","😤","🤡","👹","🌑","⛓️","🗡️","🕷️","🦂","🪦"]
GCNC_TEMPLATE = "{hater} 𝐓ꫀʀɪ 𝐌ᴀᴀ 𝐑иᦔʏ  {emoji}"
SPAM_EMOJIS = GCNC_EMOJIS
SPAM_TEMPLATE_ONE = """{hater}
🍧
　ＴＵＭＨＡＲＩ　ＭＡＩＹＡ　ＫＩ　ＨＯＧＩ　ＡＢ　ＳＡＡＬＯ　ＳＡＡＬ　ＣＵＤＡＩ
🎀
　 ＢＹ　" BINAYAK" {emoji}
🐜"""


def log_event(level, tag, msg):
    entry = {"ts": time.time(), "level": level, "tag": tag, "msg": msg}
    LOG_RING.append(entry)
    for q in list(LOG_SUBSCRIBERS):
        try: q.put_nowait(entry)
        except Exception: LOG_SUBSCRIBERS.remove(q)


def render_gcnc_title(hater):
    return GCNC_TEMPLATE.format(hater=hater.strip(), emoji=random.choice(GCNC_EMOJIS))


def render_spam_text(hater):
    e = random.choice(SPAM_EMOJIS)
    return "\n\n".join(SPAM_TEMPLATE_ONE.format(hater=hater.strip(), emoji=e) for _ in range(5))


class ProxyIn(BaseModel): raw: str
class ProxyPoolRaw(BaseModel): raw: str
class AccountIn(BaseModel):
    username: str = ""; sessionid: str = ""; csrftoken: str = ""; ds_user_id: str = ""; device_id: str = ""; active: bool = True
class ProxyBind(BaseModel): proxy_id: str
class ProxyPoolIn(BaseModel): proxy_ids: list[str]
class SessionIn(BaseModel):
    sessionid: str; csrftoken: str = ""; ds_user_id: str = ""; device_id: str = ""
class GcUrlIn(BaseModel): url: str
class ThreadIn(BaseModel): thread: str
class EngineCall(BaseModel):
    engine: str; account_id: str; payload: Optional[dict] = None
class GroupCreateIn(BaseModel):
    usernames: list[str]; count: int = 1; title: str = "New Group"; account_id: str = ""
class DriverCall(BaseModel):
    driver: str; account_id: str; action: str = "health"; payload: Optional[dict] = None


def parse_proxy(raw):
    raw = raw.strip()
    if not raw: raise ValueError("empty")
    if "://" in raw: return raw
    if "@" in raw: return f"http://{raw}"
    parts = raw.split(":")
    if len(parts) == 2: return f"http://{parts[0]}:{parts[1]}"
    if len(parts) == 4:
        host, port, user, pwd = parts
        return f"http://{user}:{pwd}@{host}:{port}"
    raise ValueError(f"bad proxy: {raw}")


def mask_proxy(url):
    if "@" in url:
        scheme, rest = url.split("://", 1); _, hp = rest.split("@", 1)
        return f"{scheme}://***@{hp}"
    return url


def resolve_account_proxy(acc):
    pid = acc.get("proxy_id")
    return PROXIES[pid]["url"] if pid and pid in PROXIES else None


def build_headers(acc, content_type="application/x-www-form-urlencoded"):
    h = {
        "User-Agent": IG_UA,
        "x-ig-app-id": IG_APP_ID,
        "x-instagram-ajax": IG_AJAX,
        "x-ig-www-claim": "0",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Content-Type": content_type,
    }
    if acc.get("sessionid"):
        cookie = f"sessionid={acc['sessionid']}"
        if acc.get("csrftoken"): cookie += f"; csrftoken={acc['csrftoken']}"
        if acc.get("ds_user_id"): cookie += f"; ds_user_id={acc['ds_user_id']}"
        h["Cookie"] = cookie
    if acc.get("csrftoken"):
        h["x-csrftoken"] = acc["csrftoken"]
    return h


def _fresh_headers(acc, content_type="application/x-www-form-urlencoded"):
    h = build_headers(acc, content_type)
    h["x-ig-request-id"] = uuid.uuid4().hex[:16]
    h["x-ig-client-context"] = uuid.uuid4().hex
    return h


def _gate(aid): return ACCOUNT_GATES.setdefault(aid, asyncio.Lock())
def _stamp_fire(aid): LAST_FIRE[aid] = time.time()


async def _wait_inter_op(aid):
    d = time.time() - LAST_FIRE.get(aid, 0)
    if d < MIN_INTER_OP_GAP: await asyncio.sleep(MIN_INTER_OP_GAP - d)


def _rate_allow(aid):
    now = time.time(); b = RATE_BUCKETS.setdefault(aid, [])
    b[:] = [t for t in b if now - t < 60]
    if len(b) >= MAX_OPS_PER_MIN: return False
    b.append(now); return True


def _jitter(base, jit):
    lo = max(MIN_GAP, base - jit); hi = base + jit
    a, b = random.uniform(lo, hi), random.uniform(lo, hi)
    s = (a + b) / 2.0
    s += (hi - s) * random.uniform(0.0, 0.15)
    return max(lo, int(round(s)))


def _apply_cooldown(aid, code):
    st = STATS.setdefault(aid, {})
    streak = THROTTLE_STREAK.get(aid, 0) + 1; THROTTLE_STREAK[aid] = streak
    if code == 429:
        st["cooldown_until"] = time.time() + COOLDOWN_ON_429
        st["last_status"] = f"throttled 429 (backoff {int(COOLDOWN_ON_429)}s)"
    elif code in (401, 403):
        st["cooldown_until"] = time.time() + COOLDOWN_ON_401
        st["last_status"] = f"auth backoff {int(COOLDOWN_ON_401)}s"
    else:
        st["last_status"] = f"soft error {code}"
    st["throttle_streak"] = streak
    if streak >= 3:
        st["cooldown_until"] = time.time() + 30.0
        st["last_status"] = "3x throttle streak -> 30s buffer"


def _clear_streak(aid):
    THROTTLE_STREAK[aid] = 0
    st = STATS.get(aid)
    if st: st["throttle_streak"] = 0; st["cooldown_until"] = 0


def _rotate_proxy(aid):
    pool = PROXY_POOLS.get(aid, [])
    if len(pool) < 2: return None
    idx = (PROXY_ROTATE_IDX.get(aid, 0) + 1) % len(pool)
    PROXY_ROTATE_IDX[aid] = idx
    pid = pool[idx]; acc = ACCOUNTS.get(aid)
    if acc: acc["proxy_id"] = pid
    log_event("warn", "proxy", f"rotated @{ACCOUNTS[aid]['username']} -> {PROXIES[pid]['display']}")
    return PROXIES[pid]["url"]


def _resolve_thread(acc, payload=None):
    payload = payload or {}
    t = str(payload.get("thread_id", "")).strip()
    if t: return t
    t = str(acc.get("thread_id", "")).strip()
    if t: return t
    url = str(acc.get("gc_url") or GC_GLOBAL.get("url") or "").strip()
    if "instagram.com/direct/t/" in url:
        return url.split("/direct/t/")[1].split("/")[0].split("?")[0]
    return url


async def _guarded_form(aid, url, data, tag="op"):
    """Form-encoded POST with crusher + rotation. Used by broadcast/text and threads/rename."""
    acc = ACCOUNTS.get(aid)
    if not acc: return 0, "account gone"
    for _ in range(2):
        proxy = resolve_account_proxy(acc)
        headers = _fresh_headers(acc, "application/x-www-form-urlencoded")
        try:
            async with httpx.AsyncClient(proxy=proxy, timeout=25.0, follow_redirects=True) as c:
                r = await c.post(url, headers=headers, data=data)
            code, body = r.status_code, r.text[:400]
            if code == 429:
                wait = 30; ra = r.headers.get("retry-after")
                if ra and ra.isdigit(): wait = min(60, int(ra))
                log_event("warn", "crusher", f"{tag} 429 — waiting {wait}s")
                _rotate_proxy(aid); await asyncio.sleep(wait); continue
            if code in (401, 403):
                log_event("warn", "crusher", f"{tag} {code} — retry: {body[:120]}")
                await asyncio.sleep(5); continue
            return code, body
        except httpx.ProxyError as e:
            log_event("warn", "crusher", f"{tag} proxy error — rotating ({e})")
            _rotate_proxy(aid); await asyncio.sleep(3); continue
        except Exception as e:
            return 0, f"error: {e}"
    return 429, "crusher exhausted retries"


async def _guarded_json(aid, url, payload, tag="op"):
    """JSON POST with crusher. Used by create_group_thread and upload/avatar endpoints."""
    acc = ACCOUNTS.get(aid)
    if not acc: return 0, "account gone"
    for _ in range(2):
        proxy = resolve_account_proxy(acc)
        headers = _fresh_headers(acc, "application/json")
        try:
            async with httpx.AsyncClient(proxy=proxy, timeout=25.0, follow_redirects=True) as c:
                r = await c.post(url, headers=headers, json=payload)
            code, body = r.status_code, r.text[:400]
            if code == 429:
                wait = 30; ra = r.headers.get("retry-after")
                if ra and ra.isdigit(): wait = min(60, int(ra))
                log_event("warn", "crusher", f"{tag} 429 — waiting {wait}s")
                _rotate_proxy(aid); await asyncio.sleep(wait); continue
            if code in (401, 403):
                log_event("warn", "crusher", f"{tag} {code} — retry: {body[:120]}")
                await asyncio.sleep(5); continue
            return code, body
        except httpx.ProxyError as e:
            log_event("warn", "crusher", f"{tag} proxy error — rotating ({e})")
            _rotate_proxy(aid); await asyncio.sleep(3); continue
        except Exception as e:
            return 0, f"error: {e}"
    return 429, "crusher exhausted retries"


async def _guarded_get(acc, url):
    proxy = resolve_account_proxy(acc)
    headers = _fresh_headers(acc, "application/json")
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=15.0, follow_redirects=True) as c:
            r = await c.get(url, headers=headers)
        return r.status_code, r.text[:300]
    except Exception as e: return 0, str(e)


async def _rename_once(acc, thread_id, hater):
    title = hater if "𝐓ꫀʀɪ" in hater else render_gcnc_title(hater)
    return await _guarded_form(acc["id"],
        "https://i.instagram.com/api/v1/direct_v2/threads/rename/",
        {"thread_id": thread_id, "title": title}, "rename")


async def _dm_once(acc, thread_id, hater):
    text = hater if "\n" in hater else render_spam_text(hater)
    # broadcast/text takes form-urlencoded; thread_ids is a JSON-stringified list
    data = {
        "thread_ids": json.dumps([thread_id]),
        "text": text,
        "action": "send_item",
    }
    return await _guarded_form(acc["id"],
        "https://i.instagram.com/api/v1/direct_v2/threads/broadcast/text/",
        data, "dm")


async def _check_thread(acc, tid):
    proxy = resolve_account_proxy(acc)
    # direct GET first
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=15.0, follow_redirects=True) as c:
            r = await c.get(f"https://i.instagram.com/api/v1/direct_v2/threads/{tid}/",
                            headers=_fresh_headers(acc, "application/json"))
        if r.status_code == 200 and "thread" in r.text:
            return True
    except Exception:
        pass
    # fallback: scan inbox
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True) as c:
            r2 = await c.get("https://i.instagram.com/api/v1/direct_v2/inbox/?thread_message_limit=1",
                             headers=_fresh_headers(acc, "application/json"))
        if r2.status_code == 200:
            for t in r2.json().get("inbox", {}).get("threads", []):
                if str(t.get("thread_id", "")) == str(tid):
                    return True
    except Exception:
        pass
    return False


async def _find_thread_by_title(acc, title):
    proxy = resolve_account_proxy(acc)
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True) as c:
            r = await c.get("https://i.instagram.com/api/v1/direct_v2/inbox/?thread_message_limit=1",
                            headers=_fresh_headers(acc, "application/json"))
        if r.status_code != 200: return None
        for t in r.json().get("inbox", {}).get("threads", []):
            if str(t.get("thread_title", "")).lower() == title.lower():
                return str(t.get("thread_id", ""))
    except Exception: pass
    return None


async def _set_gc_icon(acc, image_path, thread_id):
    proxy = resolve_account_proxy(acc)
    try:
        with open(image_path, "rb") as f: img = f.read()
        h = _fresh_headers(acc)
        h.pop("Content-Type", None)
        async with httpx.AsyncClient(proxy=proxy, timeout=30.0, follow_redirects=True) as c:
            up = await c.post("https://i.instagram.com/api/v1/upload/photo/", headers=h,
                              files={"photo": ("icon.jpg", img, "image/jpeg")})
        uid = up.json().get("upload_id", "") if up.status_code == 200 else ""
        if not uid: return up.status_code, up.text[:200]
        for url in ["https://i.instagram.com/api/v1/direct_v2/threads/avatar/",
                    f"https://i.instagram.com/api/v1/direct_v2/threads/{thread_id}/avatar/",
                    "https://i.instagram.com/api/v1/direct_v2/threads/update_group_avatar/"]:
            code, body = await _guarded_form(acc["id"], url, {"thread_id": thread_id, "upload_id": uid}, "icon")
            if code in (200, 201): return code, body
        return 400, "all avatar endpoints rejected"
    except Exception as e: return 0, f"error: {e}"


async def _send_photo_once(acc, image_path, thread_id):
    proxy = resolve_account_proxy(acc)
    try:
        with open(image_path, "rb") as f: img = f.read()
        h = _fresh_headers(acc)
        h.pop("Content-Type", None)
        async with httpx.AsyncClient(proxy=proxy, timeout=30.0, follow_redirects=True) as c:
            up = await c.post("https://i.instagram.com/api/v1/upload/photo/", headers=h,
                              files={"photo": ("photo.jpg", img, "image/jpeg")})
        uid = up.json().get("upload_id", "") if up.status_code == 200 else ""
        if not uid: return up.status_code, up.text[:200]
        data = {"thread_ids": json.dumps([thread_id]), "upload_id": uid, "action": "send_item"}
        return await _guarded_form(acc["id"],
            "https://i.instagram.com/api/v1/direct_v2/threads/broadcast/",
            data, "photo-send")
    except Exception as e: return 0, f"error: {e}"


async def _op_loop(aid):
    cfg = LOOP_CFG.get(aid, {}); st = STATS.setdefault(aid, {}); kind = cfg.get("kind", "rename")
    while aid in LOOPS and not LOOPS[aid].done():
        try:
            acc = ACCOUNTS.get(aid)
            if not acc or not acc.get("active"): st["last_status"] = "paused"; await asyncio.sleep(5); continue
            now = time.time()
            if now < st.get("cooldown_until", 0):
                await asyncio.sleep(max(1, st["cooldown_until"] - now)); continue
            tid = cfg.get("thread_id", "")
            if not tid: st["last_status"] = "no thread id"; await asyncio.sleep(10); continue
            if not _rate_allow(aid): st["last_status"] = "rate capped"; await asyncio.sleep(30); continue

            async with _gate(aid):
                await _wait_inter_op(aid); _stamp_fire(aid)
                if kind == "rename": code, body = await _rename_once(acc, tid, cfg.get("hater", "locked"))
                elif kind == "photo": code, body = await _send_photo_once(acc, acc.get("photo_sender_image", ""), tid)
                else: code, body = await _dm_once(acc, tid, cfg.get("hater", "hi"))

            if code in (200, 201):
                if kind == "rename":
                    st["renames"] = st.get("renames", 0) + 1
                    st["current_title"] = render_gcnc_title(cfg.get("hater", "locked"))
                    st["last_status"] = f"renamed -> {st['current_title'][:30]}"
                elif kind == "photo":
                    st["photos_sent"] = st.get("photos_sent", 0) + 1; st["last_status"] = "photo sent"
                else:
                    st["dm_sent"] = st.get("dm_sent", 0) + 1; st["last_status"] = "spam sent"
                _clear_streak(aid)
                log_event("info", "loop", f"{kind} ok @{acc['username']}")
            else:
                st["errors"] = st.get("errors", 0) + 1
                if code in (401, 403, 429): _apply_cooldown(aid, code)
                else: st["last_status"] = f"op fail {code}"
                log_event("error", "loop", f"{kind} fail {code} @{acc['username']} body: {body[:200]}")

            st["last_op_ts"] = time.time()
            base = PHOTO_SENDER_INTERVAL if kind == "photo" else (BASE_DELAY_RENAME if kind == "rename" else BASE_DELAY_DM)
            jit = PHOTO_SENDER_JITTER if kind == "photo" else (JITTER_RENAME if kind == "rename" else JITTER_DM)
            delay = _jitter(cfg.get("interval", base), cfg.get("jitter", jit))
            st["next_op_ts"] = time.time() + delay
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            st["last_status"] = "stopped"; raise
        except Exception as e:
            st["errors"] = st.get("errors", 0) + 1; st["last_status"] = f"loop error: {e}"
            await asyncio.sleep(15)


async def _gcpfp_loop(aid):
    st = STATS.setdefault(aid, {})
    while True:
        try:
            acc = ACCOUNTS.get(aid)
            if not acc: st["last_status"] = "account deleted"; return
            if not acc.get("active"): st["last_status"] = "paused"; await asyncio.sleep(5); continue
            now = time.time()
            if now < st.get("cooldown_until", 0): await asyncio.sleep(max(1, st["cooldown_until"] - now)); continue
            img = acc.get("gcpfp_image", ""); tid = _resolve_thread(acc)
            if not img or not tid or not os.path.exists(img):
                st["last_status"] = "missing image/thread"; await asyncio.sleep(10); continue
            async with _gate(aid):
                await _wait_inter_op(aid); _stamp_fire(aid)
                code, _ = await _set_gc_icon(acc, img, tid)
            if code in (200, 201):
                st["gcpfp_sets"] = st.get("gcpfp_sets", 0) + 1; st["last_status"] = "icon set"; _clear_streak(aid)
                log_event("info", "gcpfp", f"icon set ok @{acc['username']} (#{st['gcpfp_sets']})")
            else:
                st["errors"] = st.get("errors", 0) + 1
                if code in (401, 403, 429): _apply_cooldown(aid, code)
                else: st["last_status"] = f"icon fail {code}"
                log_event("error", "gcpfp", f"icon fail {code} @{acc['username']}")
            st["last_op_ts"] = time.time(); st["next_op_ts"] = time.time() + GCPFP_INTERVAL
            await asyncio.sleep(GCPFP_INTERVAL)
        except asyncio.CancelledError:
            st["last_status"] = "stopped"; raise
        except Exception as e:
            st["errors"] = st.get("errors", 0) + 1; st["last_status"] = f"gcpfp error: {e}"
            await asyncio.sleep(15)


async def _thread_handler_loop(aid):
    cfg = LOOP_CFG.get(aid, {}); st = STATS.setdefault(aid, {})
    while aid in LOOPS and not LOOPS[aid].done():
        try:
            acc = ACCOUNTS.get(aid)
            if not acc or not acc.get("active"): await asyncio.sleep(5); continue
            tid = cfg.get("thread_id", "")
            if not tid: await asyncio.sleep(15); continue
            ok = await _check_thread(acc, tid); st["thread_ok"] = ok
            if ok:
                RECOVER_ATTEMPTS[aid] = 0; st["last_status"] = "thread ok"
                await asyncio.sleep(45); continue
            RECOVER_ATTEMPTS[aid] = RECOVER_ATTEMPTS.get(aid, 0) + 1
            log_event("warn", "recover", f"thread {tid} dead @{acc['username']} (attempt {RECOVER_ATTEMPTS[aid]})")
            new_tid = None
            fb = cfg.get("fallback_threads", [])
            if fb: new_tid = fb.pop(0); log_event("info", "recover", f"rebound fallback -> {new_tid}")
            if not new_tid and cfg.get("hater"):
                found = await _find_thread_by_title(acc, cfg["hater"])
                if found: new_tid = found; log_event("info", "recover", f"found in inbox -> {new_tid}")
            if new_tid:
                cfg["thread_id"] = new_tid; st["thread_id"] = new_tid; st["thread_ok"] = True
                st["last_status"] = f"recovered -> {new_tid}"
                RECOVER_ATTEMPTS[aid] = 0; RECOVERED_COUNT[aid] = RECOVERED_COUNT.get(aid, 0) + 1
                if cfg.get("kind") == "rename" and cfg.get("hater"):
                    await _guarded_form(aid, "https://i.instagram.com/api/v1/direct_v2/threads/rename/",
                                        {"thread_id": new_tid, "title": render_gcnc_title(cfg["hater"])}, "recover-rename")
            else:
                st["last_status"] = f"thread dead — recovery failed (attempt {RECOVER_ATTEMPTS[aid]})"
                log_event("error", "recover", f"no replacement thread for @{acc['username']}")
            await asyncio.sleep(60)
        except asyncio.CancelledError: raise
        except Exception as e:
            st["last_status"] = f"recoverer error: {e}"; await asyncio.sleep(45)


async def start_loop(acc, kind, **kwargs):
    aid = acc["id"]
    if not acc.get("sessionid"): return {"http_status": 0, "error": "account has no sessionid"}
    if aid in LOOPS and not LOOPS[aid].done():
        return {"http_status": 200, "status_detail": "already running", "state": STATS.get(aid)}
    thread_id = kwargs.get("thread_id") or _resolve_thread(acc, kwargs)
    if not thread_id: return {"http_status": 0, "error": "no thread id on account"}
    if kind == "rename": base, jit = BASE_DELAY_RENAME, JITTER_RENAME
    elif kind == "photo": base, jit = PHOTO_SENDER_INTERVAL, PHOTO_SENDER_JITTER
    else: base, jit = BASE_DELAY_DM, JITTER_DM
    hater = kwargs.get("hater") or kwargs.get("title") or kwargs.get("text", "locked")
    cfg = {"kind": kind, "thread_id": thread_id, "hater": hater,
           "title": render_gcnc_title(hater) if kind == "rename" else "",
           "text": render_spam_text(hater) if kind == "dm" else "",
           "interval": max(MIN_GAP, int(kwargs.get("interval", base))),
           "jitter": max(0, int(kwargs.get("jitter", jit))),
           "fallback_threads": kwargs.get("fallback_threads", [])}
    LOOP_CFG[aid] = cfg; st = STATS.setdefault(aid, {})
    st.update(thread_id=cfg["thread_id"], last_status="starting",
              next_op_ts=time.time() + _jitter(cfg["interval"], cfg["jitter"]),
              interval_sec=cfg["interval"], jitter_sec=cfg["jitter"])
    LOOPS[aid] = asyncio.create_task(_op_loop(aid))
    HANDLERS[aid] = asyncio.create_task(_thread_handler_loop(aid))
    log_event("info", "loop", f"{kind} loop started @{acc['username']} ({cfg['interval']}s ±{cfg['jitter']}s)")
    return {"http_status": 200, "status_detail": f"{kind} loop started",
            "interval_sec": cfg["interval"], "jitter_sec": cfg["jitter"], "state": st}


def make_account(username, sessionid="", csrftoken="", ds_user_id="", device_id="", active=True):
    aid = str(uuid.uuid4())[:8]
    acc = {"id": aid, "username": username, "active": active, "proxy_id": None,
           "sessionid": sessionid, "csrftoken": csrftoken, "ds_user_id": ds_user_id,
           "device_id": device_id or uuid.uuid4().hex[:16], "gc_url": "", "thread_id": "",
           "created_at": time.time()}
    ACCOUNTS[aid] = acc
    STATS[aid] = {"renames": 0, "dm_sent": 0, "photos_sent": 0, "gcpfp_sets": 0, "errors": 0,
                  "thread_ok": None, "last_op_ts": 0, "next_op_ts": 0, "cooldown_until": 0,
                  "last_status": "idle", "thread_id": "", "current_title": "", "throttle_streak": 0}
    return acc


@app.get("/api/proxies")
async def list_proxies(): return [{"id": p["id"], "display": p["display"], "url": p["url"]} for p in PROXIES.values()]


@app.post("/api/proxies")
async def add_proxy(body: ProxyIn):
    try: n = parse_proxy(body.raw)
    except ValueError as e: raise HTTPException(400, str(e))
    pid = str(uuid.uuid4())[:8]
    PROXIES[pid] = {"id": pid, "url": n, "display": mask_proxy(n), "added_at": time.time()}
    log_event("info", "proxy", f"proxy added: {PROXIES[pid]['display']}")
    return PROXIES[pid]


@app.delete("/api/proxies/{pid}")
async def del_proxy(pid: str):
    if pid not in PROXIES: raise HTTPException(404, "proxy not found")
    del PROXIES[pid]
    for a in ACCOUNTS.values():
        if a.get("proxy_id") == pid: a["proxy_id"] = None
    return {"ok": True}


@app.get("/api/proxies/{pid}/test")
async def test_proxy(pid: str):
    p = PROXIES.get(pid)
    if not p: raise HTTPException(404, "proxy not found")
    try:
        async with httpx.AsyncClient(proxy=p["url"], timeout=12.0) as c:
            r = await c.get("https://api.ipify.org?format=json")
        return {"ok": True, "ip": r.json().get("ip"), "status": r.status_code}
    except Exception as e: return {"ok": False, "error": str(e)}


@app.post("/api/accounts/{aid}/proxy-pool/raw")
async def set_pool_raw(aid: str, body: ProxyPoolRaw):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    lines = [l.strip() for l in body.raw.splitlines() if l.strip()]
    ids = []
    for raw in lines:
        try: n = parse_proxy(raw)
        except Exception: continue
        pid = str(uuid.uuid4())[:8]
        PROXIES[pid] = {"id": pid, "url": n, "display": mask_proxy(n), "added_at": time.time()}
        ids.append(pid)
    if not ids: raise HTTPException(400, "no valid proxies in input")
    PROXY_POOLS[aid] = ids; PROXY_ROTATE_IDX[aid] = 0
    acc["proxy_id"] = ids[0]
    log_event("info", "proxy", f"@{acc['username']} pool set — {len(ids)} proxies")
    return {"ok": True, "count": len(ids), "pool": ids}


@app.get("/api/accounts")
async def list_accounts(): return list(ACCOUNTS.values())


@app.post("/api/accounts")
async def add_account(body: AccountIn):
    if not body.sessionid.strip(): raise HTTPException(400, "sessionid required")
    username = body.username.strip() or f"id_{body.sessionid[:8]}"
    acc = make_account(username, body.sessionid.strip(), body.csrftoken.strip(),
                       body.ds_user_id.strip(), body.device_id.strip(), body.active)
    log_event("info", "add-id", f"@{acc['username']} added")
    return acc


@app.post("/api/accounts/{aid}/session")
async def set_session(aid: str, body: SessionIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    acc.update(sessionid=body.sessionid, csrftoken=body.csrftoken, ds_user_id=body.ds_user_id, device_id=body.device_id)
    log_event("info", "session", f"session updated for @{acc['username']}")
    return acc


@app.post("/api/accounts/{aid}/thread")
async def set_thread(aid: str, body: ThreadIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    t = body.thread.strip()
    if "instagram.com/direct/t/" in t:
        t = t.split("/direct/t/")[1].split("/")[0].split("?")[0]
    acc["thread_id"] = t
    log_event("info", "thread", f"@{acc['username']} thread set -> {t}")
    return {"ok": True, "thread_id": t}


@app.post("/api/accounts/{aid}/toggle")
async def toggle_account(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    acc["active"] = not acc["active"]; return acc


@app.post("/api/accounts/{aid}/proxy")
async def bind_proxy(aid: str, body: ProxyBind):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if body.proxy_id not in PROXIES: raise HTTPException(404, "proxy not found")
    acc["proxy_id"] = body.proxy_id
    log_event("info", "proxy", f"@{acc['username']} bound to {PROXIES[body.proxy_id]['display']}")
    return acc


@app.post("/api/accounts/{aid}/proxy-pool")
async def set_pool(aid: str, body: ProxyPoolIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    valid = [p for p in body.proxy_ids if p in PROXIES]
    PROXY_POOLS[aid] = valid; PROXY_ROTATE_IDX[aid] = 0
    if valid: acc["proxy_id"] = valid[0]
    return {"ok": True, "pool": valid}


@app.post("/api/accounts/{aid}/gc-url")
async def set_gc_url(aid: str, body: GcUrlIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    acc["gc_url"] = body.url.strip()
    if "instagram.com/direct/t/" in acc["gc_url"]:
        acc["thread_id"] = acc["gc_url"].split("/direct/t/")[1].split("/")[0].split("?")[0]
    return acc


@app.delete("/api/accounts/{aid}")
async def del_account(aid: str):
    if aid not in ACCOUNTS: raise HTTPException(404, "account not found")
    for d in (LOOPS, HANDLERS):
        t = d.pop(aid, None)
        if t and not t.done(): t.cancel()
    LOOP_CFG.pop(aid, None); STATS.pop(aid, None); PROXY_POOLS.pop(aid, None)
    log_event("warn", "add-id", f"account @{ACCOUNTS[aid]['username']} deleted")
    del ACCOUNTS[aid]; return {"ok": True}


@app.get("/api/gc-url")
async def get_gc_url(): return GC_GLOBAL


@app.post("/api/gc-url")
async def set_gc_url(body: GcUrlIn):
    GC_GLOBAL["url"] = body.url.strip(); return GC_GLOBAL


@app.get("/api/stats")
async def get_stats():
    now = time.time(); out = []
    for aid, st in STATS.items():
        acc = ACCOUNTS.get(aid)
        if not acc: continue
        running = aid in LOOPS and not LOOPS[aid].done()
        cfg = LOOP_CFG.get(aid, {})
        cooldown = max(0, int(st.get("cooldown_until", 0) - now))
        next_in = max(0, int(st.get("next_op_ts", 0) - now)) if running else 0
        session_ok = bool(acc.get("sessionid")) and cooldown < 60
        out.append({
            "account_id": aid, "username": acc["username"], "active": acc["active"],
            "running": running, "kind": cfg.get("kind", ""),
            "thread_id": st.get("thread_id") or cfg.get("thread_id", ""),
            "title": st.get("current_title") or cfg.get("title", ""),
            "renames": st.get("renames", 0), "dm_sent": st.get("dm_sent", 0),
            "photos_sent": st.get("photos_sent", 0), "gcpfp_sets": st.get("gcpfp_sets", 0),
            "errors": st.get("errors", 0), "thread_ok": st.get("thread_ok"),
            "recover_attempts": RECOVER_ATTEMPTS.get(aid, 0),
            "recovered_total": RECOVERED_COUNT.get(aid, 0),
            "throttle_streak": st.get("throttle_streak", 0),
            "session_ok": session_ok,
            "last_op_ts": int(st.get("last_op_ts", 0)),
            "next_in_sec": next_in, "cooldown_sec": cooldown,
            "interval_sec": cfg.get("interval", 0), "jitter_sec": cfg.get("jitter", 0),
            "last_status": st.get("last_status", ""),
            "driver_loop_running": running,
            "driver_loop_kind": cfg.get("kind", ""),
        })
    return out


@app.get("/api/logs")
async def get_logs(limit: int = 200): return list(LOG_RING)[-limit:]


@app.get("/api/logs/stream")
async def log_stream():
    q = asyncio.Queue(); LOG_SUBSCRIBERS.append(q)
    async def gen():
        for e in list(LOG_RING)[-80:]: yield f"data: {json.dumps(e)}\n\n"
        try:
            while True:
                try:
                    e = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {json.dumps(e)}\n\n"
                except asyncio.TimeoutError: yield ": keepalive\n\n"
        finally:
            if q in LOG_SUBSCRIBERS: LOG_SUBSCRIBERS.remove(q)
    return StreamingResponse(gen(), media_type="text/event-stream")


async def engine_id_login(client, acc, payload, headers):
    username = payload.get("username") or acc["username"]
    password = payload.get("password", ""); device_id = payload.get("device_id") or acc.get("device_id") or uuid.uuid4().hex[:16]
    if not password: return {"http_status": 0, "logged_in": False, "error": "password required"}
    data = {"username": username, "password": password, "device_id": device_id, "login_attempt_count": "0"}
    h = dict(headers); h["Content-Type"] = "application/x-www-form-urlencoded"
    r = await client.post("https://i.instagram.com/api/v1/accounts/login/", headers=h, data=data)
    sid = next((c.value for c in r.cookies.jar if c.name == "sessionid"), "")
    ct = next((c.value for c in r.cookies.jar if c.name == "csrftoken"), "")
    uid = next((c.value for c in r.cookies.jar if c.name == "ds_user_id"), "")
    bj = {}
    try: bj = r.json()
    except Exception: pass
    if not sid: sid = bj.get("sessionid", "")
    if sid:
        acc.update(username=username, sessionid=sid, csrftoken=ct or acc.get("csrftoken", ""),
                   ds_user_id=uid, device_id=device_id, authenticated_at=time.time())
        log_event("info", "auth", f"ID LOGIN ok @{username}")
        return {"http_status": r.status_code, "logged_in": True, "sessionid_set": True, "body": json.dumps(bj)[:200]}
    log_event("error", "auth", f"ID LOGIN fail @{username} — {r.status_code} {r.text[:120]}")
    return {"http_status": r.status_code, "logged_in": False, "error": "no sessionid in response", "body": r.text[:300]}


async def engine_gcnc_lock(client, acc, payload, headers):
    thread_id = _resolve_thread(acc, payload)
    hater = payload.get("hater") or payload.get("title", "locked")
    if not thread_id: return {"http_status": 0, "error": "no thread id on account"}
    return await start_loop(acc, "rename", thread_id=thread_id, hater=hater)


async def engine_spam_engine(client, acc, payload, headers):
    thread_id = _resolve_thread(acc, payload)
    hater = payload.get("hater") or payload.get("text", "hi")
    if not thread_id: return {"http_status": 0, "error": "no thread id on account"}
    text = hater if "\n" in hater else render_spam_text(hater)
    data = {"thread_ids": json.dumps([thread_id]), "text": text, "action": "send_item"}
    h = dict(headers); h["Content-Type"] = "application/x-www-form-urlencoded"
    r = await client.post("https://i.instagram.com/api/v1/direct_v2/threads/broadcast/text/", headers=h, data=data)
    return {"http_status": r.status_code, "body": r.text[:300]}


async def engine_photo_sender(client, acc, payload, headers): return {"http_status": 0, "error": "use photo modal"}


async def engine_gcpfp(client, acc, payload, headers):
    if not acc.get("gcpfp_image"): return {"http_status": 0, "error": "upload image first"}
    tid = _resolve_thread(acc)
    if not tid: return {"http_status": 0, "error": "no thread id on account"}
    aid = acc["id"]
    old = LOOPS.pop(aid, None)
    if old and not old.done(): old.cancel()
    STATS.setdefault(aid, {})["last_status"] = "starting"
    LOOPS[aid] = asyncio.create_task(_gcpfp_loop(aid))
    log_event("info", "gcpfp", f"loop started @{acc['username']}")
    return {"http_status": 200, "status_detail": "gcpfp loop started", "interval_sec": GCPFP_INTERVAL}


async def engine_gc_creator(client, acc, payload, headers):
    users = payload.get("recipients", [])
    title = render_gcnc_title(payload.get("hater", "New Group"))
    payload_json = {"recipient_users": [users], "thread_title": title}
    r = await client.post("https://i.instagram.com/api/v1/direct_v2/create_group_thread/",
                          headers={**headers, "Content-Type": "application/json"}, json=payload_json)
    return {"http_status": r.status_code, "body": r.text[:300]}


ENGINE_MAP = {"ID LOGIN": engine_id_login, "SPAM ENGINE": engine_spam_engine,
              "PHOTO SENDER": engine_photo_sender, "GCPFP": engine_gcpfp,
              "GCNC LOCK": engine_gcnc_lock, "GC CREATOR": engine_gc_creator}


@app.post("/api/engine")
async def run_engine(call: EngineCall):
    acc = ACCOUNTS.get(call.account_id)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("active"): raise HTTPException(400, "account is paused")
    fn = ENGINE_MAP.get(call.engine)
    if not fn: raise HTTPException(400, f"unknown engine: {call.engine}")
    if not _rate_allow(call.account_id):
        return {"status": "rate_limited", "engine": call.engine, "error": f"max {MAX_OPS_PER_MIN} ops/min"}
    proxy = resolve_account_proxy(acc); headers = build_headers(acc); started = time.time()
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True) as c:
            result = await fn(c, acc, call.payload or {}, headers)
        if "http_status" in result and result["http_status"] in (401, 403, 429):
            _apply_cooldown(call.account_id, result["http_status"])
        result["status"] = "ok" if result.get("http_status") in (200, 201) else "rejected"
        result["engine"] = call.engine; result["account"] = acc["username"]
        result["proxy"] = mask_proxy(proxy) if proxy else "direct"
        result["elapsed_ms"] = int((time.time() - started) * 1000)
        log_event("info" if result["status"] == "ok" else "warn", "engine",
                  f"{call.engine} @{acc['username']} -> {result.get('http_status')} body: {(result.get('body') or '')[:160]}")
        return result
    except httpx.ProxyError as e: return {"status": "proxy_error", "error": str(e)}
    except httpx.RequestError as e: return {"status": "request_error", "error": str(e)}


@app.post("/api/loop/start")
async def api_loop_start(body: EngineCall):
    acc = ACCOUNTS.get(body.account_id)
    if not acc: raise HTTPException(404, "account not found")
    p = body.payload or {}
    p["thread_id"] = _resolve_thread(acc, p)
    if body.engine == "GCNC LOCK": return await start_loop(acc, "rename", **p)
    if body.engine in ("SPAM ENGINE", "INSTA API DM"): return await start_loop(acc, "dm", **p)
    raise HTTPException(400, "unsupported loop kind")


@app.post("/api/accounts/{aid}/loop/stop")
async def api_loop_stop(aid: str):
    for d in (LOOPS, HANDLERS):
        t = d.pop(aid, None)
        if t and not t.done(): t.cancel()
    st = STATS.get(aid)
    if st: st["last_status"] = "stopped"; st["next_op_ts"] = 0
    LOOP_CFG.pop(aid, None); return {"ok": True, "state": st}


@app.get("/api/accounts/{aid}/loop/status")
async def api_loop_status(aid: str):
    t = LOOPS.get(aid)
    return {"running": bool(t and not t.done()), "cfg": LOOP_CFG.get(aid), "state": STATS.get(aid)}


@app.post("/api/accounts/{aid}/gcpfp/upload")
async def gcpfp_upload(aid: str, file: UploadFile = File(...), thread_id: str = Form("")):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not file.content_type or not file.content_type.startswith("image/"): raise HTTPException(400, "image required")
    ext = os.path.splitext(file.filename or "img.jpg")[1] or ".jpg"
    path = os.path.join(UPLOAD_DIR, f"gcpfp_{aid}_{int(time.time())}{ext}")
    content = await file.read()
    if len(content) > 8 * 1024 * 1024: raise HTTPException(400, "max 8MB")
    with open(path, "wb") as f: f.write(content)
    acc["gcpfp_image"] = path
    if thread_id.strip(): acc["gcpfp_thread_id"] = thread_id.strip()
    return {"ok": True, "path": path, "size": len(content), "thread_id": _resolve_thread(acc)}


@app.post("/api/accounts/{aid}/gcpfp/start")
async def gcpfp_start(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("sessionid"): raise HTTPException(400, "no sessionid")
    if not acc.get("gcpfp_image"): raise HTTPException(400, "upload image first")
    if not _resolve_thread(acc): raise HTTPException(400, "no thread id on account")
    old = LOOPS.pop(aid, None)
    if old and not old.done(): old.cancel()
    STATS.setdefault(aid, {})["last_status"] = "starting"
    LOOPS[aid] = asyncio.create_task(_gcpfp_loop(aid))
    return {"ok": True, "interval_sec": GCPFP_INTERVAL, "mode": "back-to-back"}


@app.post("/api/accounts/{aid}/gcpfp/stop")
async def gcpfp_stop(aid: str):
    t = LOOPS.pop(aid, None)
    if t and not t.done(): t.cancel()
    st = STATS.get(aid)
    if st: st["last_status"] = "stopped"; st["next_op_ts"] = 0
    return {"ok": True}


@app.post("/api/accounts/{aid}/photo/upload")
async def photo_upload(aid: str, file: UploadFile = File(...), thread_url: str = Form("")):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not file.content_type or not file.content_type.startswith("image/"): raise HTTPException(400, "image required")
    ext = os.path.splitext(file.filename or "img.jpg")[1] or ".jpg"
    path = os.path.join(UPLOAD_DIR, f"photo_{aid}_{int(time.time())}{ext}")
    content = await file.read()
    if len(content) > 8 * 1024 * 1024: raise HTTPException(400, "max 8MB")
    with open(path, "wb") as f: f.write(content)
    acc["photo_sender_image"] = path
    if thread_url.strip():
        t = thread_url.strip()
        if "instagram.com/direct/t/" in t: t = t.split("/direct/t/")[1].split("/")[0].split("?")[0]
        acc["thread_id"] = t
    return {"ok": True, "path": path, "size": len(content), "thread_id": _resolve_thread(acc)}


@app.post("/api/accounts/{aid}/photo/start")
async def photo_start(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("sessionid"): raise HTTPException(400, "no sessionid")
    if not acc.get("photo_sender_image"): raise HTTPException(400, "upload image first")
    tid = _resolve_thread(acc)
    if not tid: raise HTTPException(400, "no thread id on account")
    old = LOOPS.pop(aid, None)
    if old and not old.done(): old.cancel()
    LOOP_CFG[aid] = {"kind": "photo", "thread_id": tid, "hater": "", "title": "", "text": "",
                     "interval": PHOTO_SENDER_INTERVAL, "jitter": PHOTO_SENDER_JITTER,
                     "fallback_threads": []}
    st = STATS.setdefault(aid, {}); st["last_status"] = "starting"
    st["next_op_ts"] = time.time() + _jitter(PHOTO_SENDER_INTERVAL, PHOTO_SENDER_JITTER)
    LOOPS[aid] = asyncio.create_task(_op_loop(aid))
    HANDLERS[aid] = asyncio.create_task(_thread_handler_loop(aid))
    return {"ok": True, "interval_sec": PHOTO_SENDER_INTERVAL, "jitter_sec": PHOTO_SENDER_JITTER}


@app.post("/api/accounts/{aid}/photo/stop")
async def photo_stop(aid: str):
    for d in (LOOPS, HANDLERS):
        t = d.pop(aid, None)
        if t and not t.done(): t.cancel()
    st = STATS.get(aid)
    if st: st["last_status"] = "stopped"; st["next_op_ts"] = 0
    LOOP_CFG.pop(aid, None); return {"ok": True}


async def _resolve_user_pks(acc, usernames):
    proxy = resolve_account_proxy(acc); resolved, missing = {}, []
    async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True) as c:
        for u in usernames:
            u = u.lstrip("@").strip()
            if not u: continue
            try:
                r = await c.get(f"https://i.instagram.com/api/v1/users/web_profile_info/?username={u}",
                                headers=_fresh_headers(acc, "application/json"))
                if r.status_code == 200:
                    pk = r.json().get("data", {}).get("user", {}).get("id", "")
                    if pk: resolved[u] = str(pk)
                    else: missing.append(u)
                else: missing.append(u)
            except Exception: missing.append(u)
    return resolved, missing


async def _create_group(acc, recipient_pks, title):
    proxy = resolve_account_proxy(acc)
    payload = {"recipient_users": [recipient_pks], "thread_title": title}
    async with httpx.AsyncClient(proxy=proxy, timeout=25.0, follow_redirects=True) as c:
        r = await c.post("https://i.instagram.com/api/v1/direct_v2/create_group_thread/",
                         headers=_fresh_headers(acc, "application/json"), json=payload)
    bj = {}
    try: bj = r.json()
    except Exception: pass
    return r.status_code, bj


@app.post("/api/gc/create")
async def gc_create(body: GroupCreateIn):
    acc = ACCOUNTS.get(body.account_id)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("sessionid"): raise HTTPException(400, "no sessionid")
    clean = [u.lstrip("@").strip() for u in body.usernames if u.strip()]
    if len(clean) < 3: raise HTTPException(400, "minimum 3 usernames required")
    count = max(1, min(int(body.count), 50))
    pks, missing = await _resolve_user_pks(acc, clean)
    if len(pks) < 3:
        raise HTTPException(400, f"only {len(pks)} resolved (missing: {missing[:5]})")
    recipient_pks = list(pks.values())
    created, failed = [], []
    for i in range(count):
        title = render_gcnc_title(body.title) if body.title else render_gcnc_title("Group")
        try:
            code, resp = await _create_group(acc, recipient_pks, title)
            ig_status = str(resp.get("status", "")).lower()
            tid = str(resp.get("thread_id", ""))
            if code in (200, 201) and ig_status == "ok" and tid:
                created.append({"index": i+1, "title": title, "thread_id": tid})
                log_event("info", "gc", f"group #{i+1} created -> {tid}")
            else:
                msg = str(resp.get("message", ""))[:120] or str(resp)[:120]
                failed.append({"index": i+1, "title": title, "code": code, "ig_status": ig_status, "message": msg})
                log_event("error", "gc", f"group #{i+1} fail {code} status={ig_status} {msg}")
                if code in (401, 403, 429) or ig_status == "fail": break
        except Exception as e:
            failed.append({"index": i+1, "title": title, "error": str(e)}); break
        if i < count - 1:
            await asyncio.sleep(_jitter(12, 5))
    return {"ok": len(created) > 0, "requested": count, "created": created, "failed": failed,
            "resolved": len(pks), "missing": missing}


DRIVER_ACTION_META = {
    "health":          {"category": "Account",   "desc": "Verify session is alive"},
    "user_info":       {"category": "Account",   "desc": "Pull account profile"},
    "send_dm":         {"category": "Messaging", "desc": "Send one templated DM"},
    "rename_group":    {"category": "Group",     "desc": "Rename group once (templated)"},
    "create_group":    {"category": "Group",     "desc": "Create a group with 3+ users"},
    "infinitegcnc":    {"category": "Loops",     "desc": "Rename loop · 90s ±25s"},
    "infinitemessage": {"category": "Loops",     "desc": "DM loop · 180s ±40s"},
}


@app.get("/api/drivers")
async def list_drivers():
    return {"drivers": ["instagrapi", "aiograpi", "igrapiweb"],
            "actions": [{"key": k, **v} for k, v in DRIVER_ACTION_META.items()]}


def _make_driver(driver, acc):
    if driver == "instagrapi":
        try: from instagrapi import Client; return Client()
        except ImportError: raise HTTPException(400, "instagrapi not installed — use igrapiweb")
    if driver == "aiograpi":
        try: from aiograpi import Client; return Client()
        except ImportError: raise HTTPException(400, "aiograpi not installed — use igrapiweb")
    return None


async def _driver_login(driver, cl, acc):
    proxy = resolve_account_proxy(acc)
    if proxy:
        try: cl.set_proxy(proxy)
        except Exception: pass
    if driver == "aiograpi": await cl.login_by_sessionid(acc["sessionid"])
    else: cl.login_by_sessionid(acc["sessionid"])


async def _driver_call(driver, fn, *args, **kwargs):
    r = fn(*args, **kwargs)
    if driver == "aiograpi" and asyncio.iscoroutine(r): r = await r
    return r


async def _driver_infinite(acc, driver, action, payload):
    aid = acc["id"]
    thread_id = _resolve_thread(acc, payload)
    hater = payload.get("hater") or payload.get("text") or payload.get("title") or "locked"
    if not thread_id: raise HTTPException(400, "no thread id on account")
    if aid in LOOPS and not LOOPS[aid].done():
        return {"ok": True, "already_running": True, "driver": driver, "action": action}
    kind = "rename" if action == "infinitegcnc" else "dm"
    res = await start_loop(acc, kind, thread_id=thread_id, hater=hater)
    res.update({"driver": driver, "action": action, "account": acc["username"]})
    return res


@app.post("/api/driver/dispatch")
async def dispatch_driver(call: DriverCall):
    acc = ACCOUNTS.get(call.account_id)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("sessionid"): raise HTTPException(400, "account has no sessionid")
    driver = call.driver.lower()
    if driver not in ("instagrapi", "aiograpi", "igrapiweb"):
        raise HTTPException(400, f"unknown driver: {driver}")
    if call.action not in DRIVER_ACTION_META:
        raise HTTPException(400, f"unknown action: {call.action}")
    if call.action in ("infinitegcnc", "infinitemessage"):
        return await _driver_infinite(acc, driver, call.action, call.payload or {})
    payload = call.payload or {}
    thread_id = _resolve_thread(acc, payload)
    hater = payload.get("hater") or payload.get("text") or payload.get("title") or "locked"
    usernames = payload.get("usernames") or []
    try:
        if call.action == "send_dm":
            if not thread_id: raise HTTPException(400, "no thread id on account")
            text = render_spam_text(hater)
            if driver == "igrapiweb":
                code, body = await _guarded_form(acc["id"], "https://i.instagram.com/api/v1/direct_v2/threads/broadcast/text/",
                                                 {"thread_ids": json.dumps([thread_id]), "text": text, "action": "send_item"}, "igrapiweb.dm")
                res = {"ok": code in (200, 201), "http_status": code, "body": body[:200]}
            else:
                cl = _make_driver(driver, acc); await _driver_login(driver, cl, acc)
                r = await _driver_call(driver, cl.direct_send, text, thread_ids=[thread_id])
                res = {"ok": True, "result": str(r)[:200]}
        elif call.action == "rename_group":
            if not thread_id: raise HTTPException(400, "no thread id on account")
            title = render_gcnc_title(hater)
            if driver == "igrapiweb":
                code, body = await _guarded_form(acc["id"], "https://i.instagram.com/api/v1/direct_v2/threads/rename/",
                                                 {"thread_id": thread_id, "title": title}, "igrapiweb.rename")
                res = {"ok": code in (200, 201), "http_status": code, "body": body[:200]}
            else:
                cl = _make_driver(driver, acc); await _driver_login(driver, cl, acc)
                r = await _driver_call(driver, cl.direct_thread_update_title, thread_id, title)
                res = {"ok": True, "result": str(r)[:200]}
        elif call.action == "create_group":
            if len(usernames) < 3: raise HTTPException(400, "minimum 3 usernames")
            title = render_gcnc_title(hater)
            pks, missing = await _resolve_user_pks(acc, usernames)
            if len(pks) < 3: raise HTTPException(400, f"only {len(pks)} resolved")
            if driver == "igrapiweb":
                code, resp = await _create_group(acc, list(pks.values()), title)
                res = {"ok": code in (200, 201) and str(resp.get("status", "")).lower() == "ok",
                       "http_status": code, "response": resp}
            else:
                cl = _make_driver(driver, acc); await _driver_login(driver, cl, acc)
                r = await _driver_call(driver, cl.direct_thread_create, [list(pks.values())], title=title)
                res = {"ok": True, "result": str(r)[:200]}
        elif call.action == "health":
            if driver == "igrapiweb":
                code, body = await _guarded_get(acc, "https://i.instagram.com/api/v1/accounts/current_user/")
                res = {"ok": code == 200, "http_status": code}
            else:
                cl = _make_driver(driver, acc); await _driver_login(driver, cl, acc)
                r = await _driver_call(driver, cl.account_info)
                res = {"ok": True, "user": getattr(r, "username", str(r))[:80]}
        elif call.action == "user_info":
            if driver == "igrapiweb":
                code, body = await _guarded_get(acc, "https://i.instagram.com/api/v1/accounts/current_user/")
                res = {"ok": code == 200, "http_status": code, "body": body[:300]}
            else:
                cl = _make_driver(driver, acc); await _driver_login(driver, cl, acc)
                uid = getattr(cl, "user_id", "")
                r = await _driver_call(driver, cl.user_info, uid)
                res = {"ok": True, "info": str(getattr(r, "dict", lambda: r)())[:300]}
        else: raise HTTPException(400, f"unknown action: {call.action}")
        res.update({"driver": driver, "action": call.action, "account": acc["username"]})
        return res
    except HTTPException: raise
    except Exception as e:
        return {"ok": False, "driver": driver, "action": call.action, "error": str(e)}


@app.post("/api/accounts/{aid}/recover")
async def manual_recover(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    RECOVER_ATTEMPTS[aid] = 0; cfg = LOOP_CFG.get(aid)
    if not cfg: raise HTTPException(400, "no active loop")
    return {"ok": True, "thread_id": cfg.get("thread_id")}


@app.get("/")
async def root(): return FileResponse("index.html")