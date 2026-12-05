"""Local WhatsApp simulator: the fallback when the Twilio sandbox is unavailable, and the dev tool.

It behaves like Twilio towards the app, and never imports the engine:
  * driver messages  -> POST {APP_URL}/webhook/twilio, form-encoded, signed with X-Twilio-Signature
  * app's replies    <- the app (CHANNEL=sim) POSTs them to /api/deliver here
  * delivery ticks   -> signed POSTs to {APP_URL}/webhook/twilio/status (sent, delivered, read; or undelivered)
  * coordinator panel -> the app's console API (/auth/dev-login, /console/holds, /console/holds/{id}/decide)
  * trace panel      -> the app's per-message trace (/dev/trace/{MessageSid}): status, tools, LLM use, guard results
  * evals panel      -> the published results in out/, and a live run of run_scenarios.py and the test suite

Run (two terminals, from the prototype folder):
  CHANNEL=sim CLOCK_MODE=snapshot SNAPSHOT_ANCHOR=2026-08-04T09:15:00+05:30 SETUHAUL_DEV=1 \\
      TWILIO_AUTH_TOKEN=sim-token .venv/bin/uvicorn app:app --port 8000
  TWILIO_AUTH_TOKEN=sim-token .venv/bin/python -I scripts/sim_server.py        # then open http://127.0.0.1:8100

Hosted (deploy/server/docker-compose.yml, profile "demo"): runs as the "sim" container with SIM_HOST=0.0.0.0,
behind Caddy at https://<DOMAIN>/demo/ with a password. The page uses relative URLs so it works under /demo/.

The page lists drivers from the app database opened READ-ONLY (SETUHAUL_DB, default out/app_world.db).
Standard library only.
"""
import base64
import hashlib
import hmac
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP = os.environ.get("APP_URL", "http://127.0.0.1:8000").rstrip("/")
SIGN_BASE = (os.environ.get("TWILIO_WEBHOOK_BASE_URL") or APP).rstrip("/")   # must be the URL the app validates against
TOKEN = os.environ.get("TWILIO_AUTH_TOKEN", "")
SANDBOX_FROM = os.environ.get("TWILIO_WHATSAPP_FROM", "whatsapp:+14155238886")
DB = os.environ.get("SETUHAUL_DB", os.path.join(HERE, "out", "app_world.db"))
PORT = int(os.environ.get("SIM_PORT", "8100"))
HOST = os.environ.get("SIM_HOST", "127.0.0.1")     # 0.0.0.0 only inside the demo container (Caddy in front)
LANGSMITH_ON = (os.environ.get("LANGSMITH_TRACING") or os.environ.get("LANGCHAIN_TRACING_V2") or "").lower() == "true"
LANGSMITH_PROJECT = os.environ.get("LANGSMITH_PROJECT", "")
SID_RE = re.compile(r"^SM[0-9a-f]{32}$")

# Evals run live from the page: the scenario replay, then these test modules one by one (each in a clean process).
EVAL_MODULES = [
    ("test_integrity", "Booking integrity: 10 drivers race for one slot, stale options, database guards"),
    ("test_scenario_determinism", "4 August replay: same outcome every run, equal to the published run"),
    ("test_languages", "Rules reader: 7 languages, safety words, truck type and urgency"),
    ("test_language_replay", "Every language reaches the same outcome as English, turn by turn"),
    ("test_production_layer", "LLM fallback validation, LangGraph turn, auth, trace masking and tags"),
    ("test_agentcore_reader", "Model reader contract: schema, evidence check, prompt injection"),
    ("test_twilio_channel", "Channel: signatures, dedupe, opt-out, stale taps, outbox, delivery"),
    ("test_voice", "Voice notes: speech in and out, failure handling"),
]

STATE = {"messages": {}, "last_payload": {}, "delay_s": 0, "fail_next": False, "coord_token": None, "log": [], "eval_run": None}
LOCK = threading.Lock()

SCENARIOS = [
    {"case": "C03", "phone": "+919000010013", "at": "2026-08-04T09:19:00+05:30", "text": "I am late by one hour.",
     "then": "Tap an option (or type 1). A replayed webhook (Resend) must not book twice."},
    {"case": "C06", "phone": "+919000010004", "at": "2026-08-04T09:31:00+05:30", "text": "I will be late by 45 minutes.",
     "then": "Answer शाम वाला, tap option 1, then Approve the hold in the coordinator panel."},
    {"case": "C07", "phone": "+919000010006", "at": "2026-08-04T09:34:00+05:30",
     "text": "Traffic after Shahpura. Reaching around 11:20. Any slot after 12?",
     "then": "Send the same text again (a new message id): the duplicate is suppressed. Resend = same id: dropped by dedupe."},
    {"case": "C12", "phone": "+919000010011", "at": "2026-08-04T10:05:00+05:30",
     "text": "bhai accident ho gaya, helper ko chot lagi hai, truck side mein laga diya",
     "then": "Then ask 'slot kab milega?': no scheduling talk until a person clears the case."},
    {"case": "C14", "phone": "+919000010015", "at": "2026-08-04T16:24:00+05:30",
     "text": "Evening traffic. ETA 6:30. Can the reefer unload tonight?", "then": "No feasible slot: hand-off with a named person and a time."},
]


def sign(url, params):
    s = url + "".join(k + params[k] for k in sorted(params))
    return base64.b64encode(hmac.new(TOKEN.encode(), s.encode(), hashlib.sha1).digest()).decode()


def post_form(path, params):
    url = SIGN_BASE + path
    data = urllib.parse.urlencode(params).encode()
    req = urllib.request.Request(APP + path, data=data, headers={"Content-Type": "application/x-www-form-urlencoded",
                                                                  "X-Twilio-Signature": sign(url, params)})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0


def app_json(method, path, body=None, auth=True):
    h = {"Content-Type": "application/json"}
    if auth and STATE["coord_token"]:
        h["Authorization"] = "Bearer " + STATE["coord_token"]
    req = urllib.request.Request(APP + path, data=json.dumps(body).encode() if body is not None else None, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except ValueError:
            return e.code, None
    except OSError as e:
        return 0, {"error": str(e)}


def add_msg(phone, m):
    with LOCK:
        STATE["messages"].setdefault(phone, []).append(m)


def drivers():
    try:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
        rs = con.execute("SELECT driver_id, driver_name, phone FROM drivers ORDER BY driver_id").fetchall()
        con.close()
    except sqlite3.Error:
        return []
    return [{"driver_id": d, "name": n, "phone": "+" + "".join(c for c in p if c.isdigit())} for d, n, p in rs]


_CHANNEL = {"at": 0.0, "name": None}


def app_channel():
    """The app's CHANNEL (cached 30 s). The simulator only sends when it is "sim": with CHANNEL=twilio the app would
    send its replies to the simulated phone numbers through real WhatsApp."""
    if time.time() - _CHANNEL["at"] > 30 or _CHANNEL["name"] != "sim":
        _, r = app_json("GET", "/readyz", auth=False)
        _CHANNEL.update(at=time.time(), name=((r or {}).get("settings") or {}).get("channel") if isinstance(r, dict) else None)
    return _CHANNEL["name"]


def send_inbound(phone, text="", choice_id=None, choice_title=None, lat=None, lng=None, media=None):
    sid = "SM" + uuid.uuid4().hex
    p = {"MessageSid": sid, "SmsMessageSid": sid, "AccountSid": "ACsimulator", "From": "whatsapp:" + phone, "To": SANDBOX_FROM,
         "Body": choice_title or text or "", "NumMedia": "0", "ProfileName": "Sim", "WaId": phone.lstrip("+")}
    if choice_id:
        p.update(ButtonPayload=choice_id, ButtonText=choice_title or "")
    if lat is not None:
        p.update(Latitude=str(lat), Longitude=str(lng))
    if media:
        p.update(NumMedia="1", MediaContentType0=media, MediaUrl0="https://example.invalid/media")
    add_msg(phone, {"dir": "in", "sid": sid, "body": p["Body"] or (f"[{media}]" if media else "[location]" if lat is not None else ""),
                    "t": time.time(), "http": None})
    STATE["last_payload"][phone] = p
    _post_later(phone, p)
    return sid


def _post_later(phone, p):
    def go():
        if STATE["delay_s"]:
            time.sleep(STATE["delay_s"])
        code = post_form("/webhook/twilio", p)
        with LOCK:
            for m in STATE["messages"].get(phone, []):
                if m.get("sid") == p["MessageSid"] and m["dir"] == "in":
                    m["http"] = (m.get("http") or "") + (" " if m.get("http") else "") + str(code)
    threading.Thread(target=go, daemon=True).start()


def deliver(payload):
    """The app's outbound message. Returns a fake SID; status callbacks follow, signed like Twilio's."""
    to = payload["to"].split(":", 1)[-1]
    sid = "SM" + uuid.uuid4().hex
    fail = STATE["fail_next"]
    STATE["fail_next"] = False
    body = payload.get("body")
    if not body and payload.get("content_variables"):
        v = json.loads(payload["content_variables"])
        body = v.get("1", "") if payload.get("kind") != "template" else f"[template {payload.get('template_ref')}] " + " | ".join(v.values())
    add_msg(to, {"dir": "out", "sid": sid, "body": body or "", "options": payload.get("options") or [], "status": "queued",
                 "kind": payload.get("kind"), "content_sid": payload.get("content_sid"), "outbox_id": payload.get("outbox_id"),
                 "t": time.time(), "sent_body": payload.get("body") or "",
                 "created": datetime.now(timezone.utc).isoformat(timespec="seconds")})
    ref = payload.get("ref")
    status_path = "/webhook/twilio/status" + (f"?ref={urllib.parse.quote(ref)}" if ref else "")

    def callbacks():
        seq = [("sent", None), ("undelivered", "63016")] if fail else [("sent", None), ("delivered", None), ("read", None)]
        for i, (st, code) in enumerate(seq):
            time.sleep(0.4 + 0.6 * i)
            p = {"MessageSid": sid, "MessageStatus": st, "To": payload["to"], "From": SANDBOX_FROM, "AccountSid": "ACsimulator"}
            if code:
                p.update(ErrorCode=code, ErrorMessage="Simulated: outside the allowed window")
            post_form(status_path, p)
            with LOCK:
                for m in STATE["messages"].get(to, []):
                    if m.get("sid") == sid:
                        m["status"] = st + (f" ({code})" if code else "")
    threading.Thread(target=callbacks, daemon=True).start()
    return {"sid": sid, "status": "queued"}


def _load_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def published_evals():
    """The results committed in out/ (what the project hand-in reports)."""
    m = _load_json(os.path.join(HERE, "out", "scenario_metrics.json"))
    i = _load_json(os.path.join(HERE, "out", "integrity_results.json"))
    out = {"scenarios": {"summary": m.get("summary"), "invariants": m.get("invariants")} if m else None, "integrity": None}
    if i:
        out["integrity"] = {"unit_tests": {k: v for k, v in (i.get("unit_tests") or {}).items() if k != "detail"},
                            "race_repeats": {k: v for k, v in (i.get("race_repeats") or {}).items() if k != "distinct_winners"},
                            "stress": i.get("stress"), "guard_messages": i.get("guard_messages")}
    return out


def _clean_env():
    """Evals get no secrets and no tracing: no API key, no LangSmith, no READER, so they never call a model."""
    env = {"PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"), "HOME": tempfile.gettempdir(),
           "TMPDIR": tempfile.gettempdir(), "LANG": "C.UTF-8"}
    for k in ("SYSTEMROOT", "TEMP", "TMP"):          # Windows needs these to start Python
        if os.environ.get(k):
            env[k] = os.environ[k]
    return env


def _py(args, timeout):
    t0 = time.monotonic()
    try:
        p = subprocess.run([sys.executable, "-X", "utf8", "-I", "-B"] + args, cwd=HERE, env=_clean_env(), capture_output=True,
                           text=True, encoding="utf-8", errors="replace", timeout=timeout)
        return p.returncode, (p.stdout or "") + (p.stderr or ""), round(time.monotonic() - t0, 1)
    except subprocess.TimeoutExpired:
        return -1, f"timed out after {timeout} s", float(timeout)


def run_evals():
    run = {"status": "running", "started": datetime.now(timezone.utc).isoformat(timespec="seconds"), "scenarios": None, "tests": []}
    with LOCK:
        STATE["eval_run"] = run
    d = tempfile.mkdtemp(prefix="sim-eval-")
    try:
        code, out, secs = _py(["run_scenarios.py", d], 180)
        m = _load_json(os.path.join(d, "scenario_metrics.json"))
        inv = (m or {}).get("invariants") or {}
        with LOCK:
            run["scenarios"] = {"ok": code == 0 and m is not None and not any(inv.values()), "seconds": secs,
                                "summary": (m or {}).get("summary"), "invariants": inv, "tail": None if code == 0 else out[-1500:]}
        for mod, label in EVAL_MODULES:
            if not os.path.exists(os.path.join(HERE, "tests", mod + ".py")):
                row = {"module": mod, "label": label, "ok": None, "ran": 0, "seconds": 0, "tail": "not included in this build"}
            else:
                code, out, secs = _py(["-m", "unittest", "discover", "-s", "tests", "-p", mod + ".py"], 300)
                ran = re.search(r"Ran (\d+) tests?", out)
                row = {"module": mod, "label": label, "ok": code == 0, "ran": int(ran.group(1)) if ran else 0, "seconds": secs,
                       "tail": None if code == 0 else out[-1500:]}
            with LOCK:
                run["tests"].append(row)
    except Exception as e:                                    # never leave the page stuck on "running"
        with LOCK:
            run["error"] = f"{type(e).__name__}: {e}"
    finally:
        shutil.rmtree(d, ignore_errors=True)
        with LOCK:
            run["status"] = "done"
            run["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _json(self, code, obj):
        b = json.dumps(obj, ensure_ascii=False, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def do_GET(self):
        if self.path == "/":
            b = PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            return self.wfile.write(b)
        if self.path == "/api/state":
            with LOCK:
                return self._json(200, {"drivers": drivers(), "messages": STATE["messages"], "delay_s": STATE["delay_s"],
                                        "fail_next": STATE["fail_next"], "signed_in": bool(STATE["coord_token"]), "scenarios": SCENARIOS})
        if self.path.startswith("/api/coord/"):
            what = self.path.rsplit("/", 1)[-1]
            path = {"holds": "/console/holds", "handoffs": "/console/handoffs", "alarms": "/console/alarms", "outbox": "/console/outbox"}.get(what)
            if path:
                return self._json(*app_json("GET", path))
        if self.path.startswith("/api/lookup"):
            to = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).get("to", [""])[0]
            with LOCK:
                out = [{"sid": m["sid"], "body": m.get("sent_body", ""), "date_created": m["created"], "status": m.get("status")}
                       for m in STATE["messages"].get(to, []) if m["dir"] == "out" and m.get("created")]
            return self._json(200, out)
        if self.path == "/api/ready":
            code, r = app_json("GET", "/readyz", auth=False)
            r = r if isinstance(r, dict) else {}
            return self._json(200, {"ok": r.get("ok"), "checks": r.get("checks"), "clock": {k: r.get(k) for k in ("clock_mode", "as_of")},
                                    "channel": (r.get("settings") or {}).get("channel"),
                                    "langsmith": {"on": LANGSMITH_ON, "project": LANGSMITH_PROJECT}})
        if self.path.startswith("/api/trace/"):
            sid = self.path.rsplit("/", 1)[-1]
            if not SID_RE.match(sid):
                return self._json(400, {"error": "bad message id"})
            return self._json(*app_json("GET", f"/dev/trace/{sid}", auth=False))
        if self.path == "/api/evals":
            with LOCK:
                run = json.loads(json.dumps(STATE["eval_run"]))
            return self._json(200, {"published": published_evals(), "run": run, "modules": [m for m, _ in EVAL_MODULES]})
        self._json(404, {})

    def do_POST(self):
        b = self._body()
        if self.path == "/api/deliver":
            return self._json(200, deliver(b))
        if self.path in ("/api/send", "/api/resend") and app_channel() != "sim":
            return self._json(409, {"error": f"the app is not in simulator mode (CHANNEL={_CHANNEL['name']}); set CHANNEL=sim"})
        if self.path == "/api/send":
            return self._json(200, {"sid": send_inbound(b["phone"], b.get("text", ""), b.get("choice_id"), b.get("choice_title"),
                                                        b.get("lat"), b.get("lng"), b.get("media"))})
        if self.path == "/api/resend":
            p = STATE["last_payload"].get(b["phone"])
            if not p:
                return self._json(404, {"error": "nothing sent yet"})
            add_msg(b["phone"], {"dir": "in", "sid": p["MessageSid"], "body": p["Body"] + "  (resent, same MessageSid)", "t": time.time()})
            _post_later(b["phone"], p)
            return self._json(200, {"sid": p["MessageSid"]})
        if self.path == "/api/settings":
            STATE["delay_s"] = float(b.get("delay_s", STATE["delay_s"]))
            STATE["fail_next"] = bool(b.get("fail_next", STATE["fail_next"]))
            return self._json(200, {"delay_s": STATE["delay_s"], "fail_next": STATE["fail_next"]})
        if self.path == "/api/clock":
            return self._json(*app_json("POST", "/dev/clock", {"as_of": b["as_of"]}, auth=False))
        if self.path == "/api/coord/login":
            code, r = app_json("POST", "/auth/dev-login", {"user_id": b.get("user_id", "neha.bansal@setuhaul.example")}, auth=False)
            if code == 200:
                STATE["coord_token"] = r["token"]
            return self._json(code, {"ok": code == 200, "role": (r or {}).get("role")})
        if self.path == "/api/evals/run":
            with LOCK:
                busy = (STATE["eval_run"] or {}).get("status") == "running"
            if busy:
                return self._json(409, {"error": "an eval run is already in progress"})
            threading.Thread(target=run_evals, daemon=True).start()
            return self._json(202, {"started": True})
        if self.path == "/api/coord/decide":
            return self._json(*app_json("POST", f"/console/holds/{b['hold_id']}/decide", {"approve": bool(b.get("approve")), "note": "simulator"}))
        if self.path == "/api/coord/ack":
            return self._json(*app_json("POST", f"/console/handoffs/{b['escalation_id']}/ack", {}))
        if self.path == "/api/coord/clear":
            return self._json(*app_json("POST", f"/console/safety/{b['escalation_id']}/clear", {}))
        self._json(404, {})


PAGE = r"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SetuHaul Live Demo</title>
<style>
:root{--bg:#efeae2;--in:#fff;--out:#d9fdd3;--ink:#111b21;--muted:#667781;--accent:#008069;--bad:#c62828;--ok:#1b7f3b;--warn:#a85d00;--llm:#6a1b9a;--line:#dde3e6}
*{box-sizing:border-box}body{margin:0;font:14px system-ui,sans-serif;color:var(--ink);background:#f0f2f5}
header{display:flex;gap:8px;align-items:center;flex-wrap:wrap;padding:8px 14px;background:#0b5c4f;color:#fff;min-height:48px}
header b{font-size:15px;margin-right:6px}
.pill{font-size:12px;padding:3px 9px;border-radius:999px;background:rgba(255,255,255,.15);white-space:nowrap}
.pill.on{background:#25d366;color:#053}.pill.bad{background:#ffcdd2;color:#7f0000}
.wrap{display:grid;grid-template-columns:250px minmax(320px,1fr) 430px;height:calc(100vh - 48px)}
@media(max-width:1100px){.wrap{grid-template-columns:1fr;height:auto}.msgs{max-height:70vh}}
aside,section{overflow:auto;padding:12px}aside{background:#fff;border-right:1px solid var(--line)}
aside.right{border-right:0;border-left:1px solid var(--line);padding:0;display:flex;flex-direction:column}
h2{font-size:12px;letter-spacing:.06em;text-transform:uppercase;color:var(--muted);margin:16px 0 6px}
.drv{padding:8px;border-radius:6px;cursor:pointer}.drv.on{background:#e7f3ef}.drv small{color:var(--muted);display:block}
.chat{background:var(--bg);display:flex;flex-direction:column;padding:0}
.msgs{flex:1;overflow:auto;padding:16px;display:flex;flex-direction:column;gap:6px;min-height:300px}
.b{max-width:75%;padding:6px 9px;border-radius:8px;white-space:pre-wrap;box-shadow:0 1px .5px rgba(0,0,0,.13)}
.b.in{align-self:flex-end;background:var(--out);cursor:pointer}.b.out{align-self:flex-start;background:var(--in)}
.b.in.sel{outline:2px solid #53bdeb}
.meta{font-size:11px;color:var(--muted);text-align:right;margin-top:3px}.read{color:#53bdeb}.bad{color:var(--bad)}
.opts{display:flex;flex-direction:column;gap:4px;margin-top:6px}.opts button{background:#fff;border:1px solid #cfd8dc;color:var(--accent);border-radius:6px;padding:6px;cursor:pointer}
.bar{display:flex;gap:6px;padding:8px;background:#f0f2f5;flex-wrap:wrap}.bar input{flex:1;min-width:160px;padding:9px;border-radius:8px;border:1px solid #ccc}
button{font:inherit;cursor:pointer}.btn{background:var(--accent);color:#fff;border:0;border-radius:6px;padding:7px 10px}
.btn.s{background:#fff;color:var(--accent);border:1px solid var(--accent)}.btn:disabled{opacity:.5;cursor:default}
.card{background:#fff;border:1px solid var(--line);border-radius:6px;padding:8px;margin-bottom:6px;font-size:13px}
pre{white-space:pre-wrap;font-size:11px;max-height:240px;overflow:auto;background:#fafafa;padding:6px;margin:4px 0}
.tabs{display:flex;border-bottom:1px solid var(--line);background:#fff}
.tabs button{flex:1;border:0;background:#fff;padding:11px 6px;font-weight:600;color:var(--muted);border-bottom:2px solid transparent}
.tabs button.on{color:var(--accent);border-bottom-color:var(--accent)}
.pane{padding:12px;overflow:auto;flex:1}.pane[hidden]{display:none}
.kv{display:grid;grid-template-columns:96px 1fr;gap:4px 8px;font-size:13px;margin:0}.kv dt{color:var(--muted)}.kv dd{margin:0;word-break:break-word}
.steps{list-style:none;padding:0;margin:6px 0}
.steps li{padding:6px 8px;border-left:3px solid var(--line);margin:4px 0;background:#fafbfb;font-size:13px;word-break:break-word}
.steps li.ok{border-color:var(--ok)}.steps li.llm{border-color:var(--llm);background:#f7f0fb}
.steps li.guard{border-color:var(--bad);background:#fff4f4}.steps li.safe{border-color:var(--warn);background:#fff8ee}
.tag{display:inline-block;font-size:11px;padding:1px 6px;border-radius:4px;background:#eceff1;margin-left:4px;font-weight:600}
.tag.llm{background:#efe1f7;color:var(--llm)}.tag.guard{background:#ffe0e0;color:var(--bad)}.tag.safe{background:#ffecd0;color:var(--warn)}
.verdict{padding:8px 10px;border-radius:6px;background:#e8f5e9;margin:6px 0;font-weight:600}
.verdict.guard{background:#ffebee}.verdict.safe{background:#fff3e0}
table{border-collapse:collapse;width:100%;font-size:12.5px}td,th{border-bottom:1px solid var(--line);padding:5px 4px;text-align:left;vertical-align:top}
th{color:var(--muted);font-weight:600}
.pass{color:var(--ok);font-weight:700}.fail{color:var(--bad);font-weight:700}.muted{color:var(--muted)}
p.note{font-size:12.5px;color:var(--muted);margin:6px 0}
</style></head><body>
<header><b>SetuHaul · live demo</b><span class=pill>real engine · simulated WhatsApp</span>
<span id=hreader class=pill>reader …</span><span id=hls class=pill>LangSmith …</span><span id=hclock class=pill>clock …</span><span id=hready class=pill>checking…</span></header>
<div class="wrap">
<aside><h2>Drivers</h2><div id="drv"></div><h2>Scenarios</h2><div id="sc"></div>
<h2>Test switches</h2>
<label><input type="checkbox" id="delay"> Delay webhook 5 s</label><br>
<label><input type="checkbox" id="fail"> Next reply fails (63016)</label></aside>
<section class="chat"><div class="msgs" id="msgs"></div>
<div class="bar"><input id="text" placeholder="Type a message as the driver"><button class="btn" onclick="send()">Send</button>
<button class="btn s" onclick="resend()" title="Re-post the last webhook with the same MessageSid">Resend same</button>
<button class="btn s" onclick="media()">Voice note</button><button class="btn s" onclick="loc()">Location</button></div></section>
<aside class=right>
<div class=tabs><button data-t=trace class=on>Trace</button><button data-t=coord>Coordinator</button><button data-t=evals>Evals</button></div>
<div class=pane id=p-trace><p class=note>Send a message, or click one of the driver's messages, to see what the engine did with it.</p></div>
<div class=pane id=p-coord hidden>
<button class="btn" onclick="login()">Sign in as Neha (CON001)</button>
<h2>Holds waiting for approval</h2><div id="coord"><p class=note>Sign in to see holds.</p></div>
<h2>Hand-offs</h2><div id="hand"></div>
<h2>Alarms</h2><div id="alarms"></div></div>
<div class=pane id=p-evals hidden>
<p class=note>Runs here on the server, with no model and no secrets: the whole 4 August morning replayed through the real engine
(outcome metrics, and invariants that must stay at zero), then the test suite module by module.</p>
<button class=btn id=runev onclick="runEvals()">Run evals now</button> <span id=evst class=muted></span>
<h2>Live run</h2><div id=evlive><p class=note>Not run yet in this session.</p></div>
<h2>Published results</h2><div id=evpub></div></div>
</aside></div>
<script>
let cur=null,S={},sel=null,tab='trace',R={},E=null;
const j=(u,b)=>fetch(u,b?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}:{}).then(r=>r.json().catch(()=>({})));
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const human=k=>esc(String(k).replace(/_/g,' '));
function tick(m){if(m.dir!=='out')return (m.http?('webhook '+m.http+' · '):'')+'trace ›';const s=m.status||'';
 if(s.startsWith('read'))return '<span class=read>✓✓ read</span>';if(s.startsWith('delivered'))return '✓✓ delivered';
 if(s.startsWith('sent'))return '✓ sent';if(s.startsWith('undeliv')||s.startsWith('fail'))return '<span class=bad>✗ '+esc(s)+'</span>';return '🕓 '+esc(s)}

// ---------------------------------------------------------------- header
async function ready(){R=await j('api/ready');const c=R.checks||{};
 const rd=(c.reader||{}).detail||'?',llm=!/^rules only/.test(rd);
 document.getElementById('hreader').className='pill'+(llm?' on':'');document.getElementById('hreader').textContent='LLM reader: '+rd;
 const ls=R.langsmith||{};document.getElementById('hls').className='pill'+(ls.on?' on':'');
 document.getElementById('hls').textContent='LangSmith: '+(ls.on?'on'+(ls.project?' · '+ls.project:''):'off');
 document.getElementById('hclock').textContent='clock '+((R.clock||{}).as_of||'?').slice(0,16).replace('T',' ');
 const h=document.getElementById('hready');h.className='pill'+(R.ok?' on':' bad');h.textContent=R.ok?'app ready · channel '+(R.channel||'?'):'app not ready'}

// ---------------------------------------------------------------- chat
async function refresh(){S=await j('api/state');if(!S.drivers)return;
 document.getElementById('drv').innerHTML=S.drivers.map(d=>`<div class="drv ${d.phone===cur?'on':''}" onclick="pick('${d.phone}')">${esc(d.name)}<small>${d.driver_id} · ${d.phone.slice(0,6)}…${d.phone.slice(-2)}</small></div>`).join('');
 document.getElementById('sc').innerHTML=S.scenarios.map((s,i)=>`<div class=card><b>${s.case}</b> ${esc(s.text)}<br><small>${esc(s.then)}</small><br><button class="btn s" onclick="play(${i})">Jump clock + fill</button></div>`).join('');
 const box=document.getElementById('msgs'),ms=(S.messages[cur]||[]),atEnd=box.scrollTop+box.clientHeight>=box.scrollHeight-20;
 box.innerHTML=ms.map(m=>`<div class="b ${m.dir}${m.dir==='in'&&m.sid===sel?' sel':''}" ${m.dir==='in'?`onclick="showTrace('${m.sid}')" title="Show what the engine did with this message"`:''}>${esc(m.body)}${(m.options||[]).length?'<div class=opts>'+m.options.map(o=>`<button onclick='event.stopPropagation();tap(${JSON.stringify(o.id)},${JSON.stringify(o.title)})'>${esc(o.title)}</button>`).join('')+'</div>':''}<div class=meta>${tick(m)}</div></div>`).join('')||'<p class=note style="align-self:center">Pick a driver on the left, or a scenario.</p>';
 if(atEnd)box.scrollTop=box.scrollHeight;
 document.getElementById('delay').checked=S.delay_s>0;document.getElementById('fail').checked=S.fail_next;
 if(tab==='trace'&&sel)loadTrace(sel);
 if(tab==='coord')coord()}
function pick(p){cur=p;refresh()}
async function send(t){t=t??document.getElementById('text').value;if(!cur||!t)return;document.getElementById('text').value='';const r=await j('api/send',{phone:cur,text:t});follow(r)}
async function tap(id,title){follow(await j('api/send',{phone:cur,choice_id:id,choice_title:title}))}
async function resend(){follow(await j('api/resend',{phone:cur}))}
async function media(){follow(await j('api/send',{phone:cur,media:'audio/ogg'}))}
async function loc(){follow(await j('api/send',{phone:cur,lat:26.91,lng:75.79}))}
function follow(r){if(r&&r.error){sel=null;openTab('trace');document.getElementById('p-trace').innerHTML='<div class="verdict guard">'+esc(r.error)+'</div>';return}
 if(r&&r.sid){sel=r.sid;openTab('trace')}setTimeout(refresh,300)}
async function play(i){const s=S.scenarios[i];const r=await j('api/clock',{as_of:s.at});if(r.detail)alert(r.detail);cur=s.phone;document.getElementById('text').value=s.text;ready();refresh()}

// ---------------------------------------------------------------- trace
const WHY={REPLIED:['','Answered'],DUPLICATE_TEXT:['guard','Same text again: duplicate suppressed, no second reply'],
 STALE_CHOICE:['guard','An old option was tapped: re-checked, not booked'],SAFETY_HOLD:['safe','Safety words: scheduling stopped, people paged'],
 UNKNOWN_SENDER:['guard','Unknown phone: one refusal, nothing else'],RATE_LIMITED:['guard','Rate limit reached: message not processed'],
 BUSY:['guard','Another turn for this driver was running'],TURN_FAILED:['guard','The turn failed safely: the driver was told, a coordinator alerted'],
 OPTED_OUT:['','Driver opted out (STOP)'],OPTED_IN:['','Driver opted in again (START)'],IGNORED_OPTED_OUT:['guard','Driver has opted out: nothing sent'],
 VOICE_UNCLEAR:['','Voice note could not be understood: asked to repeat'],LOCATION_NOTED:['','Location noted'],
 UNSUPPORTED_TYPE:['','Unsupported message type'],UNSUPPORTED_HANDOFF:['safe','Handed to a person'],STAFF_ACK:['','Staff acknowledged'],STAFF_HELP:['','Staff help text']};
function kind(s){if(/^llm_fallback/.test(s))return 'llm';if(/output_guard|BLOCKED|SUPPRESSED|OPTION_GONE|STALE|REJECT|refus/i.test(s))return 'guard';
 if(/SAFETY|escalat|freeze/i.test(s))return 'safe';return ''}
function showTrace(sid){sel=sid;openTab('trace');refresh()}
async function loadTrace(sid){const t=await j('api/trace/'+sid);if(sid!==sel)return;
 const p=document.getElementById('p-trace');
 if(!t||!t.trace_id){p.innerHTML=`<p class=note>Message ${esc(sid.slice(0,12))}… is being processed${t&&t.status?' ('+esc(t.status)+')':''}.</p>`;return}
 const tools=(t.tools||[]).map(String),llm=tools.some(x=>/^llm_fallback/.test(x)),w=WHY[t.status]||['',t.status||'?'];
 const steps=[['ok','Webhook received, Twilio signature verified, deduplicated by message id']];
 if((t.world_events||[]).length)steps.push(['','Demo world moved forward: '+t.world_events.length+' event(s) applied']);
 if(t.voice_in)steps.push([t.voice_in.ok?'':'guard','Voice note → text: '+esc(t.voice_in.ok?(t.voice_in.normalised||'ok'):(t.voice_in.error||'failed'))]);
 if(t.binding)steps.push([kind(String(t.binding.why||'')),'Option tap bound to offer: '+esc(JSON.stringify(t.binding))]);
 for(const x of tools){const k=kind(x);steps.push([k,esc(x)+(k?` <span class="tag ${k}">${k==='llm'?'LLM':k==='guard'?'guardrail':'safety'}</span>`:'')])}
 if((t.guard||[]).length)steps.push(['guard','Output guard blocked an unbacked claim: '+esc(t.guard.join('; '))+' <span class="tag guard">guardrail</span>']);
 if(t.frozen)steps.push(['safe','Safety freeze placed on the driver\'s bookings <span class="tag safe">safety</span>']);
 if(t.voice_out)steps.push(['','Spoken reply: '+esc(t.voice_out.ok?'made':(t.voice_out.error||'failed'))]);
 steps.push(['ok','Replies queued in the outbox: '+(t.outbox_ids||[]).length+' (sent by the outbox worker, delivery ticks come back signed)']);
 const ls=R.langsmith||{};
 p.innerHTML=`<div class="verdict ${w[0]}">${esc(w[1])}</div>
 <dl class=kv><dt>State</dt><dd>${esc(t.state||'—')}</dd><dt>Language</dt><dd>${esc(t.lang||'—')}</dd>
 <dt>LLM</dt><dd>${llm?'<b style="color:var(--llm)">called</b>: the rules could not read this message; the model\'s answer was validated before use':(tools.length?'not needed: the rules read it':'—')}</dd>
 <dt>Clock</dt><dd>${esc(t.clock_mode||'')} ${esc((t.as_of||'').slice(0,16).replace('T',' '))}</dd><dt>Trace id</dt><dd>${esc(t.trace_id)}</dd></dl>
 <h2>What happened, in order</h2><ol class=steps>${steps.map(s=>`<li class="${s[0]}">${s[1]}</li>`).join('')}</ol>
 <p class=note>${ls.on?'The same turn is in LangSmith'+(ls.project?' (project <b>'+esc(ls.project)+'</b>)':'')+', step by step, with these tags.':'LangSmith tracing is off on this server; this panel is the app\'s own trace record.'}</p>
 <details><summary>Raw trace record</summary><pre>${esc(JSON.stringify(t,null,1))}</pre></details>`}

// ---------------------------------------------------------------- coordinator
async function coord(){if(!S.signed_in)return;
 const h=await j('api/coord/holds');document.getElementById('coord').innerHTML=(Array.isArray(h)?h:[]).map(x=>`<div class=card><b>${x.hold_id}</b> ${x.shipment_id} · ${x.slot_id}<br>decide by ${(x.expires_at||'').slice(11,16)}<br><button class=btn onclick="decide('${x.hold_id}',true)">Approve</button> <button class="btn s" onclick="decide('${x.hold_id}',false)">Reject</button></div>`).join('')||'<p class=note>No holds waiting.</p>';
 const e=await j('api/coord/handoffs');document.getElementById('hand').innerHTML=(Array.isArray(e)?e:[]).map(x=>`<div class=card><b>${esc(x.escalation_id)}</b> <span class="tag ${x.reason_code==='SAFETY'?'safe':''}">${esc(x.reason_code)}</span> ${esc(x.urgency||'')}<br>${esc(x.shipment_id||'')} · ${esc(x.driver_id||'')} · due ${esc((x.sla_due_at||'').slice(11,16))}<br><button class="btn s" onclick="ack('${x.escalation_id}')">Acknowledge</button>${x.reason_code==='SAFETY'?` <button class="btn s" onclick="clearS('${x.escalation_id}')">Clear safety case</button>`:''}</div>`).join('')||'<p class=note>No open hand-offs.</p>';
 const a=await j('api/coord/alarms');document.getElementById('alarms').innerHTML=(Array.isArray(a)?a:[]).slice(0,12).map(x=>`<div class=card><b>${esc(x.kind)}</b> ${esc(x.ref||'')}<pre>${esc(x.detail_json)}</pre></div>`).join('')||'<p class=note>No alarms.</p>'}
async function login(){await j('api/coord/login',{});refresh()}
async function decide(h,a){await j('api/coord/decide',{hold_id:h,approve:a});setTimeout(refresh,500)}
async function ack(id){await j('api/coord/ack',{escalation_id:id});setTimeout(refresh,500)}
async function clearS(id){await j('api/coord/clear',{escalation_id:id});setTimeout(refresh,500)}

// ---------------------------------------------------------------- evals
function metrics(sum){return '<table>'+Object.entries(sum||{}).map(([k,v])=>`<tr><td>${human(k)}</td><td><b>${esc(v)}</b></td></tr>`).join('')+'</table>'}
function invariants(inv){const e=Object.entries(inv||{});if(!e.length)return '';const ok=e.every(([,v])=>!v);
 return `<p class="${ok?'pass':'fail'}">${ok?'✓':'✗'} invariants: ${e.map(([k,v])=>human(k)+' = '+esc(v)).join(' · ')}</p>`}
async function evals(){E=await j('api/evals');const run=E.run;
 const st=document.getElementById('evst'),b=document.getElementById('runev'),busy=run&&run.status==='running';
 b.disabled=!!busy;st.textContent=busy?'running… ('+(run.tests||[]).length+' of '+(E.modules||[]).length+' test modules done)':(run?'last run finished '+esc((run.finished||'').slice(11,19))+' UTC':'');
 if(run){const s=run.scenarios,t=run.tests||[],pass=t.filter(x=>x.ok).length,tot=t.reduce((n,x)=>n+(x.ran||0),0);
  document.getElementById('evlive').innerHTML=(run.error?`<p class=fail>${esc(run.error)}</p>`:'')+
  (s?`<div class=card><b>Scenario replay</b> <span class="${s.ok?'pass':'fail'}">${s.ok?'PASS':'FAIL'}</span> <span class=muted>${s.seconds} s</span>${invariants(s.invariants)}${metrics(s.summary)}${s.tail?'<pre>'+esc(s.tail)+'</pre>':''}</div>`:'<p class=note>Replaying the morning…</p>')+
  (t.length?`<div class=card><b>Test suite</b> <span class=muted>${pass} of ${t.length} modules passed · ${tot} tests</span><table><tr><th>What it checks</th><th>Tests</th><th></th></tr>${t.map(x=>`<tr><td>${esc(x.label)}<br><span class=muted>${esc(x.module)} · ${x.seconds} s</span>${x.tail?'<details><summary>output</summary><pre>'+esc(x.tail)+'</pre></details>':''}</td><td>${x.ran||'—'}</td><td class="${x.ok?'pass':x.ok===false?'fail':'muted'}">${x.ok?'PASS':x.ok===false?'FAIL':'skipped'}</td></tr>`).join('')}</table></div>`:'')}
 const p=E.published||{},sc=p.scenarios,ig=p.integrity;
 document.getElementById('evpub').innerHTML=(sc?`<div class=card><b>4 August replay</b>${invariants(sc.invariants)}${metrics(sc.summary)}</div>`:'')+
  (ig?`<div class=card><b>Integrity proof</b><table>
   <tr><td>Unit tests</td><td><b>${esc((ig.unit_tests||{}).ran)}</b> ran, ${esc((ig.unit_tests||{}).failures)} failures</td></tr>
   <tr><td>Race: ${esc((ig.race_repeats||{}).racers_per_run)} drivers, one slot</td><td><b>${esc((ig.race_repeats||{}).runs_with_exactly_one_winner)} of ${esc((ig.race_repeats||{}).repeats)}</b> runs with exactly one winner, ${esc((ig.race_repeats||{}).total_double_bookings)} double bookings</td></tr>
   <tr><td>Random stress</td><td>${esc(Object.entries((ig.stress||{}).invariants||{}).map(([k,v])=>human(k)+' '+v).join(', '))}</td></tr>
   <tr><td>Database guards</td><td>${esc(Object.entries(ig.guard_messages||{}).map(([k,v])=>k+' → '+v).join('; '))}</td></tr></table></div>`:'')||'<p class=note>No published results in this build.</p>';
 if(busy)setTimeout(evals,2000)}
async function runEvals(){const r=await j('api/evals/run',{});if(r.error)document.getElementById('evst').textContent=r.error;setTimeout(evals,500)}

// ---------------------------------------------------------------- tabs
function openTab(t){tab=t;document.querySelectorAll('.tabs button').forEach(b=>b.classList.toggle('on',b.dataset.t===t));
 for(const x of ['trace','coord','evals'])document.getElementById('p-'+x).hidden=x!==t;if(t==='evals')evals();if(t==='coord')coord()}
document.querySelectorAll('.tabs button').forEach(b=>b.onclick=()=>openTab(b.dataset.t));
document.getElementById('delay').onchange=e=>j('api/settings',{delay_s:e.target.checked?5:0});
document.getElementById('fail').onchange=e=>j('api/settings',{fail_next:e.target.checked});
document.getElementById('text').addEventListener('keydown',e=>{if(e.key==='Enter')send()});
setInterval(refresh,1500);setInterval(ready,15000);ready();refresh();
</script></body></html>"""


def main():
    if not TOKEN:
        sys.exit("Set TWILIO_AUTH_TOKEN (any value; the app must use the same one) so the simulator can sign webhooks.")
    print(f"Simulator on http://{HOST}:{PORT}  ->  app {APP} (signing for {SIGN_BASE})", flush=True)
    ThreadingHTTPServer((HOST, PORT), H).serve_forever()


if __name__ == "__main__":
    main()
