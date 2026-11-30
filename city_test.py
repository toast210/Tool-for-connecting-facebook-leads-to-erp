"""Tests for the city lookup (strict matching), the daily unmatched-cities email and its one-click
links. Runs locally against a mock GeoNames, a mock ERPNext and a local SMTP server; exits 1 on
any failure. Uses no GeoNames credits.

    pip install aiosmtpd
    python city_test.py
"""
import asyncio
import email
import email.policy
import http.server
import json
import logging
import os
import re
import socket
import sqlite3
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlparse

from aiosmtpd.controller import Controller

d = tempfile.mkdtemp()
GEO_USER = "geo-user-123456"
PUBLIC = "https://leads.example.test"
LINK_SECRET = "a-link-secret-that-is-long-enough-1234"


# ---------------------------------------------------------------- mock GeoNames + ERPNext
def place(gid, name, state, pop, alts=(), ascii=None):
    return {"geonameId": gid, "name": name, "asciiName": ascii or name, "toponymName": name, "adminName1": state,
            "countryName": "India", "countryCode": "IN", "population": pop,
            "alternateNames": [{"name": a, "lang": "en"} for a in alts]}


PLACES = [
    place(1, "Ludhiana", "Punjab", 1545368),
    place(2, "Ludhiana", "Haryana", 0),                  # a village: must not make Ludhiana ambiguous
    place(3, "Aurangabad", "Maharashtra", 1175116),
    place(4, "Aurangābād", "Bihar", 102244, ascii="Aurangabad"),   # real GeoNames: accented main name
    place(12, "Patiāla", "Punjab", 446246, ascii="Patiala"),
    place(5, "Mumbai", "Maharashtra", 12691836, ["Bombay"]),
    place(6, "Delhi", "National Capital Territory of Delhi", 10927986),
    place(7, "Chandigarh", "Chandigarh", 960787, ["CHD"]),
    place(8, "Amritsar", "Punjab", 1132761),
    place(9, "Meerut", "Uttar Pradesh", 1305429),
    place(10, "Lodha", "Uttar Pradesh", 6000),           # looks like "ldh" but is not its name
    place(11, "Jalandhar", "Punjab", 862886),
]
Q_EXTRA = {"ldh": [10]}       # full-text search "finding" Lodha for ldh, as a real search might
geo = {"mode": "ok", "calls": [], "lock": threading.Lock()}
erp = {"mode": "ok", "received": []}


class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        b = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):                        # GeoNames searchJSON
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        with geo["lock"]:
            geo["calls"].append(q)
        if geo["mode"] == "limit":
            return self._send(200, {"status": {"message": "the hourly limit of 1000 credits has been exceeded",
                                               "value": 19}})
        if geo["mode"] == "down":
            return self._send(503, {})
        if u.path != "/searchJSON" or q.get("username") != GEO_USER or q.get("featureClass") != "P":
            return self._send(200, {"status": {"message": "bad query in test", "value": 99}})
        if "isNameRequired" in q and "name_equals" in q:      # what the real GeoNames answers
            return self._send(200, {"status": {"message": "search term missing", "value": 14}})
        if "name_equals" in q:
            hits = [p for p in PLACES if q["name_equals"].lower() in (p["name"].lower(), p["asciiName"].lower())]
        elif "q" in q:
            words = q["q"].lower().split()
            hits = [p for p in PLACES
                    if any(w == p["name"].lower() or w in [a["name"].lower() for a in p["alternateNames"]]
                           for w in words) or q["q"].lower() == p["adminName1"].lower()]
            hits += [p for p in PLACES if p["geonameId"] in Q_EXTRA.get(q["q"].lower(), [])]
            hits = hits[:int(q.get("maxRows", 20))]
        else:
            hits = []
        self._send(200, {"totalResultsCount": len(hits), "geonames": hits})

    def do_POST(self):                       # ERPNext
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if erp["mode"] == "500":
            return self._send(500, {})
        erp["received"].append(body)
        self._send(200, {"message": {"name": f"CRM-LEAD-{len(erp['received']):05d}"}})


srv = http.server.HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
url = f"http://127.0.0.1:{srv.server_port}"

# ---------------------------------------------------------------- local SMTP
inbox = []
smtp_state = {"mode": "ok"}


class Mail:
    async def handle_DATA(self, server, session, envelope):
        if smtp_state["mode"] == "fail":
            return "554 rejected in test"
        if smtp_state["mode"] == "slow":
            await asyncio.sleep(2)
        inbox.append(email.message_from_bytes(envelope.content, policy=email.policy.default))
        return "250 OK"


_s = socket.socket()
_s.bind(("127.0.0.1", 0))
SMTP_PORT = _s.getsockname()[1]
_s.close()
Controller(Mail(), hostname="127.0.0.1", port=SMTP_PORT).start()

WEB_KEY = "website-key-one-1234567890"
ALERT = {"smtp_host": "127.0.0.1", "smtp_port": SMTP_PORT, "security": "none", "from": "leads@example.com",
         "to": "owner@example.com"}
CITY = {"geonames_username": GEO_USER, "base_url": url,
        "state_names": {"National Capital Territory of Delhi": "Delhi"}}
REPORT = {**CITY, "daily_report": True, "public_base_url": PUBLIC + "/", "link_secret": LINK_SECRET}
BASE = {"verify_token": "vt-123456", "app_secret": "appsecret1", "admin_api_key": "adminkey1",
        "graph_base_url": url, "erpnext": {"lead_url": url + "/lead"},
        "pages": {"P1": {"page_access_token": "TOKEN_ABCDEFG"}},
        "website": {"api_key": WEB_KEY}, "alert_email": ALERT}


def write_cfg(cfg, n=[0]):
    json.dump(cfg, open(d + "/c.json", "w"))
    n[0] += 1
    t = time.time() + n[0] * 5
    os.utime(d + "/c.json", (t, t))


write_cfg(BASE)               # starts without city_lookup: feature off
os.environ.update(CREDENTIALS_PATH=d + "/c.json", DATABASE_PATH=d + "/t.db", DISABLE_WORKER="1",
                  LOG_LEVEL="CRITICAL")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import webhook as w  # noqa: E402
from leadsvc import cities, city_report  # noqa: E402
from leadsvc.routes import city_links  # noqa: E402
from leadsvc.worker import maintenance  # noqa: E402

logs = []


class Capture(logging.Handler):
    def emit(self, record):
        logs.append(record.getMessage())


lg = logging.getLogger("fb-leads")
lg.addHandler(Capture())
lg.setLevel(logging.INFO)
lg.propagate = False

c = w.app.test_client()
A = {"X-Admin-Key": "adminkey1"}
FAILS = []
REAL_CLOCK = city_report.clock


def chk(name, ok, detail=None):
    print(("PASS " if ok else "FAIL ") + name + ("" if ok or detail is None else f"   -> {detail}"))
    if not ok:
        FAILS.append(name)


def enrich(city, count=True, **extra):
    p = {"Name": "Test", "City": city, **extra}
    res = cities.enrich_payload(p, w.get_config(), "T", count=count)
    return p, res


def calls():
    return len(geo["calls"])


def row(key):
    return cities.get_row(key)


# ---------------------------------------------------------------- feature off
p, res = enrich("ludhiana")
chk("off: payload untouched, no GeoNames call", p == {"Name": "Test", "City": "ludhiana"} and calls() == 0, p)
chk("off: cities.db created next to the lead db", os.path.exists(d + "/cities.db"))

write_cfg({**BASE, "city_lookup": CITY})

# ---------------------------------------------------------------- strict matching: the spec's table
p, res = enrich("chd")
chk("chd -> Chandigarh via alternate name (q search)",
    res == "resolved" and (p["City"], p["State"], p["Country"]) == ("Chandigarh", "Chandigarh", "India"), p)
p, res = enrich("Bombay")
chk("Bombay -> Mumbai, Maharashtra, India",
    (p["City"], p["State"], p["Country"]) == ("Mumbai", "Maharashtra", "India"), p)
p, res = enrich("Ludhiana City 141001")
chk("Ludhiana City 141001 -> Ludhiana, Punjab, India (village elsewhere ignored)",
    (p["City"], p["State"], p["Country"]) == ("Ludhiana", "Punjab", "India"), p)
p, res = enrich("Punjab")
r = row("punjab")
chk("Punjab (a state) -> not_found, unchanged, suggestion stored",
    res == "not_found" and p == {"Name": "Test", "City": "Punjab"} and r["suggested_city"] == "Ludhiana", (p, r))
p, res = enrich("Delhi Road, Meerut")
r = row("delhi road meerut")
chk("Delhi Road, Meerut -> not_found, unchanged, suggestion Delhi",
    res == "not_found" and p["City"] == "Delhi Road, Meerut" and "State" not in p
    and r["suggested_city"] == "Delhi", (p, r))
p, res = enrich("ldh")
r = row("ldh")
chk("ldh -> never Lodha: not_found, unchanged, Lodha only as suggestion",
    res == "not_found" and p["City"] == "ldh" and r["suggested_city"] == "Lodha"
    and r["suggested_state"] == "Uttar Pradesh" and r["suggested_population"] == 6000, (p, r))
p, res = enrich("aurangabad")
r = row("aurangabad")
chk("Aurangabad -> ambiguous: city + country, no state",
    res == "ambiguous" and (p["City"], p["Country"]) == ("Aurangabad", "India") and "State" not in p, p)
chk("ambiguous: largest candidate kept as suggestion",
    (r["suggested_city"], r["suggested_state"]) == ("Aurangabad", "Maharashtra"), r)
p, res = enrich("Aurangabad", State="Bihar")
chk("ambiguous: a State the form already had is kept", p.get("State") == "Bihar", p)
p, res = enrich("delhi")
chk("state_names renames the GeoNames state", p.get("State") == "Delhi", p)
p, res = enrich("patiala")
chk("accented GeoNames name: matched via asciiName, ERPNext gets the plain spelling",
    (p["City"], p["State"]) == ("Patiala", "Punjab"), p)
p, res = enrich("qwertyville")
r = row("qwertyville")
chk("nothing returned at all -> not_found, no suggestion", res == "not_found" and r["suggested_city"] is None, r)
chk("no fuzzy request and no name= search is ever sent",
    all("fuzzy" not in q and "name" not in q for q in geo["calls"]), [q for q in geo["calls"] if "name" in q][:2])
chk("full-text search limited to 10 rows", all(q.get("maxRows") == "10" for q in geo["calls"] if "q" in q))
chk("isNameRequired never sent (GeoNames rejects it with name_equals)",
    not any("isNameRequired" in q for q in geo["calls"]))
q0 = geo["calls"][0]
chk("query: username, populated places, India, full style",
    (q0.get("username"), q0.get("featureClass"), q0.get("country"), q0.get("style")) == (GEO_USER, "P", "IN", "FULL"))
p, res = enrich("ab")
chk("too short: no lookup", res is None and p["City"] == "ab")

# ---------------------------------------------------------------- usage counting
n = calls()
before = row("ldh")
enrich("LDH ", count=True)
after = row("ldh")
chk("cache hit: no GeoNames call", calls() == n)
chk("count=True: hits +1, last_seen_at and typed_example updated",
    after["hits"] == before["hits"] + 1 and after["typed_example"] == "LDH" and after["last_seen_at"], after)
chk("counting never changes updated_at (links stay valid)", after["updated_at"] == before["updated_at"])
enrich("ldh", count=False)
chk("count=False (retry/requeue): hits unchanged", row("ldh")["hits"] == after["hits"])

# ---------------------------------------------------------------- GeoNames failures
geo["mode"] = "limit"
logs.clear()
p, res = enrich("Bathinda")
chk("limit reached: sent as typed, nothing cached", res is None and p["City"] == "Bathinda" and row("bathinda") is None)
chk("limit reached: warning logged without the username",
    any("limit" in m for m in logs) and not any(GEO_USER in m for m in logs), logs)
geo["mode"] = "down"
p, res = enrich("Bathinda")
chk("GeoNames down: sent as typed, nothing cached", res is None and row("bathinda") is None)
geo["mode"] = "ok"

# ---------------------------------------------------------------- ignore
r = c.post("/admin/cities/ignore", json={"alias": "Junk Town"}, headers=A)
chk("admin ignore", r.status_code == 200 and r.get_json()["result"] == "ignored"
    and r.get_json()["source"] == "manual", r.get_json())
n = calls()
p, res = enrich("junk town")
chk("ignored: sent as typed, GeoNames never asked", res == "ignored" and p["City"] == "junk town" and calls() == n, p)
chk("admin: result=ignored filter",
    [a["alias"] for a in c.get("/admin/cities?result=ignored", headers=A).get_json()["aliases"]] == ["junk town"])
chk("admin ignore: alias required", c.post("/admin/cities/ignore", json={}, headers=A).status_code == 400)
chk("admin ignore: needs the key", c.post("/admin/cities/ignore", json={"alias": "abc"}).status_code == 401)

# ---------------------------------------------------------------- end to end, counting leads not attempts
write_cfg({**BASE, "city_lookup": REPORT})
erp["mode"] = "500"
c.post("/webhook/website-leads", headers={"X-Website-Key": WEB_KEY},
       json={"submission_id": "c-1", "name": "Asha Kaur", "phone": "+91 98765 43210",
             "email": "asha@example.com", "city": "Jalandhar"})
w.run_once()                                   # attempt 1 fails at ERPNext
erp["mode"] = "ok"
sqlite3.connect(d + "/t.db").execute("UPDATE leads SET next_attempt_at='2000-01-01T00:00:00Z'").connection.commit()
w.run_once()                                   # attempt 2 succeeds
got = erp["received"][-1] if erp["received"] else {}
chk("end to end: ERPNext gets corrected City, State, Country",
    (got.get("City"), got.get("State"), got.get("Country")) == ("Jalandhar", "Punjab", "India"), got)
chk("end to end: a retried lead counts once", row("jalandhar")["hits"] == 1, row("jalandhar"))
c.post("/webhook/website-leads", headers={"X-Website-Key": WEB_KEY},
       json={"submission_id": "c-2", "name": "Ravi Test", "phone": "+91 98765 43211", "city": "<script>alert(1)</script>"})
w.run_once()
chk("end to end: unmatched city sent as typed", erp["received"][-1].get("City") == "<script>alert(1)</script>")

# ---------------------------------------------------------------- daily report schedule
IST = timezone(timedelta(hours=5, minutes=30))
base_day = datetime.now(timezone.utc).astimezone(IST).date()


def at(day_offset, hh, mm):
    local = datetime(base_day.year, base_day.month, base_day.day, hh, mm, tzinfo=IST) + timedelta(days=day_offset)
    return local.astimezone(timezone.utc)


def set_clock(t):
    city_report.clock = lambda: t


set_clock(at(0, 16, 59))
chk("schedule: nothing before 17:00 IST", city_report.maybe_send_report() is None and not inbox)
set_clock(at(0, 17, 0))
results = []
ths = [threading.Thread(target=lambda: results.append(city_report.maybe_send_report())) for _ in range(2)]
[t.start() for t in ths]
[t.join() for t in ths]
senders = [x for x in results if isinstance(x, threading.Thread)]
[t.join(10) for t in senders]
chk("schedule: at 17:00 exactly one of two threads sends", len(senders) == 1 and len(inbox) == 1, (results, len(inbox)))
set_clock(at(0, 17, 30))
maintenance()                                  # the real caller; must not send again
chk("schedule: never twice in one day", len(inbox) == 1)
chk("reported items marked", row("ldh")["reported_at"] is not None and row("punjab")["reported_at"] is not None)

# ---- email content
msg = inbox[0]
text = msg.get_body(preferencelist=("plain",)).get_content()
page = msg.get_body(preferencelist=("html",)).get_content()
new_count = int(re.search(r"NEW \((\d+)\)", text).group(1))
today = at(0, 17, 0).astimezone(IST).strftime("%d %b %Y").lstrip("0")
chk("email: subject with count and date", msg["Subject"] == f"[FB Leads] {new_count} new unmatched cities - {today}",
    msg["Subject"])
chk("email: to alert_email.to", msg["To"] == "owner@example.com")
chk("email: intro and New section", text.startswith("Leads with these cities were sent to ERPNext as typed.")
    and "NEW (" in text and "STILL WAITING" not in text)
chk("email: no lead names, phones or emails",
    not any(x in text + page for x in ("Asha", "Ravi", "98765", "asha@example.com")))
links = re.findall(re.escape(PUBLIC) + r"/webhook/city-link\?t=([\w.\-]+)", text)
cfg = w.get_config()
acts = {}
for tok in links:
    pl = city_report.read_token(cfg, tok, at(0, 17, 0))
    acts.setdefault(pl["k"], set()).add(pl["a"])
chk("email: three links for an item with a suggestion", acts.get("ldh") == {"map_suggested", "map_other", "ignore"},
    acts.get("ldh"))
chk("email: no 'map to suggestion' without one", acts.get("qwertyville") == {"map_other", "ignore"},
    acts.get("qwertyville"))
chk("email: ambiguous item listed with its note", "aurangabad" in acts and "more than one state" in text)
chk("email: ignored and resolved spellings not listed", "junk town" not in acts and "chandigarh" not in acts
    and "jalandhar" not in acts)
chk("email: lead-typed <script> escaped in HTML",
    "&lt;script&gt;" in page and "<script>alert" not in page, page[:300])
chk("email: suggestion with population", "Lodha, Uttar Pradesh, India (pop. 6,000)" in text)
chk("email: links expire in 7 days",
    city_report.read_token(cfg, links[0], at(0, 17, 0))["exp"] == int((at(0, 17, 0) + timedelta(days=7)).timestamp()))

# ---- a day with nothing new
set_clock(at(1, 17, 5))
chk("schedule: day with no new items sends nothing", city_report.maybe_send_report() == "nothing_new" and len(inbox) == 1)
chk("schedule: ...and is not retried that day", city_report.maybe_send_report() is None)

# ---- SMTP failure, retry after 15 minutes
enrich("Nowhere Nagar")
smtp_state["mode"] = "fail"
set_clock(at(2, 17, 0))
th = city_report.maybe_send_report()
th.join(10)
chk("SMTP failure: not marked reported", row("nowhere nagar")["reported_at"] is None and len(inbox) == 1)
smtp_state["mode"] = "ok"
set_clock(at(2, 17, 10))
chk("SMTP failure: no retry before 15 minutes", city_report.maybe_send_report() is None and len(inbox) == 1)
set_clock(at(2, 17, 16))
th = city_report.maybe_send_report()
th.join(10)
chk("SMTP failure: retried after 15 minutes and marked", len(inbox) == 2 and row("nowhere nagar")["reported_at"])
text2 = inbox[1].get_body(preferencelist=("plain",)).get_content()
chk("Still waiting holds previously reported items", "NEW (1)" in text2 and "STILL WAITING" in text2
    and '"LDH"' in text2.split("STILL WAITING")[1], text2[:400])     # shown as last typed

# ---- the send never pauses the caller
enrich("Slowpur")
smtp_state["mode"] = "slow"
set_clock(at(3, 17, 0))
t0 = time.time()
th = city_report.maybe_send_report()
took = time.time() - t0
chk("send runs in the background: maintenance returns before SMTP answers",
    isinstance(th, threading.Thread) and took < 1.0 and th.is_alive(), took)
th.join(10)
smtp_state["mode"] = "ok"
chk("background send completes", len(inbox) == 3)

# ---------------------------------------------------------------- one-click links
city_report.clock = REAL_CLOCK
cfg = w.get_config()
now_ts = time.time() + 3600


def token(action, key, exp=None):
    return city_report.make_token(cfg, action, row(key), exp or now_ts)


def get(tok):
    return c.get("/webhook/city-link", query_string={"t": tok})


def post(tok, **form):
    return c.post("/webhook/city-link", data={"t": tok, **form})


t_map = token("map_suggested", "ldh")
t_ign = token("ignore", "ldh")
before = row("ldh")
r = get(t_map)
chk("link GET: confirmation page, nothing changed",
    r.status_code == 200 and b"Lodha" in r.data and b"Confirm" in r.data and row("ldh") == before, r.status_code)
chk("link GET: required headers",
    r.headers.get("Cache-Control") == "no-store" and r.headers.get("X-Robots-Tag") == "noindex"
    and r.headers.get("Referrer-Policy") == "no-referrer"
    and r.headers.get("Content-Security-Policy") == "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'")
r = post(t_map)
chk("link POST map_suggested applies", r.status_code == 200 and b"Done" in r.data
    and (row("ldh")["city"], row("ldh")["source"]) == ("Lodha", "manual"), r.data[:200])
n = calls()
p, res = enrich("ldh")
chk("next lead uses the new mapping, no GeoNames call", p["City"] == "Lodha" and calls() == n, p)
chk("same link again: harmless 'Already done'", post(t_map).status_code == 200 and b"Already done" in post(t_map).data)
r1, r2 = get(t_ign), post(t_ign)
chk("stale link (spelling changed after the email): 409 on GET and POST, nothing changed",
    r1.status_code == 409 and r2.status_code == 409 and row("ldh")["result"] == "resolved", (r1.status_code, r2.status_code))

t_other = token("map_other", "delhi road meerut")
r = get(t_other)
chk("link GET map_other: form with country India", r.status_code == 200 and b'name="city"' in r.data
    and b'value="India"' in r.data)
r = post(t_other, city="", state="", country="India")
chk("link POST map_other: city required", r.status_code == 400 and row("delhi road meerut")["source"] == "geonames")
r = post(t_other, city="Meerut", state="Uttar Pradesh", country="India")
chk("link POST map_other applies the typed values", r.status_code == 200
    and (row("delhi road meerut")["city"], row("delhi road meerut")["state"]) == ("Meerut", "Uttar Pradesh"))
r = post(token("ignore", "qwertyville"))
chk("link POST ignore applies", r.status_code == 200 and row("qwertyville")["result"] == "ignored")
chk("ignored spelling not overwritten by GeoNames", enrich("qwertyville")[1] == "ignored")
cities.forget("brand new")
r = post(city_report.make_token(cfg, "ignore", {"alias": "brand new", "updated_at": ""}, now_ts))
chk("link for an unknown alias: applied anyway", r.status_code == 200 and row("brand new")["result"] == "ignored")

tok = token("ignore", "punjab")
body, sig = tok.split(".")
tampered = body[:-2] + ("A" if body[-2] != "A" else "B") + body[-1] + "." + sig
chk("tampered token -> 400", get(tampered).status_code == 400 and post(tampered).status_code == 400)
other = token("map_other", "aurangabad")
chk("signature from another link -> 400", get(body + "." + other.split(".")[1]).status_code == 400)
chk("expired token -> 410", get(token("ignore", "punjab", exp=time.time() - 1)).status_code == 410)
chk("garbage token -> 400", get("not-a-token").status_code == 400)
secret_logged = any(LINK_SECRET in m or tok in m for m in logs)
chk("token and secret never logged", not secret_logged)
chk("redact() hides link_secret", LINK_SECRET not in w.redact(f"secret={LINK_SECRET}"))

# ---------------------------------------------------------------- admin report endpoint
enrich("Fresh Spelling")
r = c.post("/admin/cities/report", json={"dry_run": True}, headers=A)
j = r.get_json()
chk("admin report dry run: returns items, marks nothing",
    r.status_code == 200 and j["dry_run"] and [x["alias"] for x in j["new"]] == ["fresh spelling"]
    and row("fresh spelling")["reported_at"] is None and "NEW (1)" in j["text"], j)
n_mail = len(inbox)
r = c.post("/admin/cities/report", json={"dry_run": False}, headers=A)
chk("admin report send: email sent and items marked", r.status_code == 200 and r.get_json()["sent"]
    and len(inbox) == n_mail + 1 and row("fresh spelling")["reported_at"])
chk("admin report: bad dry_run -> 400", c.post("/admin/cities/report", json={"dry_run": "yes"}, headers=A).status_code == 400)
chk("admin forget also un-ignores", c.delete("/admin/cities/junk town", headers=A).status_code == 200
    and row("junk town") is None)

# ---------------------------------------------------------------- rate limit
city_links._recent.clear()
codes = [get(t_map).status_code for _ in range(31)]
chk("rate limit: 31st request in a minute -> 429", codes[:30].count(429) == 0 and codes[30] == 429, codes[-3:])
city_links._recent.clear()

# ---------------------------------------------------------------- no personal data in cities.db
dump = []
con = sqlite3.connect(d + "/cities.db")
for (tname,) in con.execute("SELECT name FROM sqlite_master WHERE type='table'"):
    for rec in con.execute(f"SELECT * FROM {tname}"):
        dump += [str(v) for v in rec]
cols = {r_[1] for r_ in con.execute("PRAGMA table_info(city_aliases)")}
blob = " ".join(dump)
chk("cities.db: no lead names, phones, emails, ids or sources",
    not any(x in blob for x in ("Asha", "Ravi", "98765", "@example.com", "web-c-", "Website"))
    and not cols & {"sample_lead", "sample_name", "origins"}, sorted(cols))

# ---------------------------------------------------------------- migration of an old cities.db
old = d + "/old_cities.db"
con = sqlite3.connect(old)
con.executescript("""CREATE TABLE city_aliases (alias TEXT PRIMARY KEY, result TEXT NOT NULL, city TEXT, state TEXT,
    country TEXT, geoname_id INTEGER, source TEXT NOT NULL, hits INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
    INSERT INTO city_aliases VALUES('mohali','resolved','Mohali','Punjab','India',1,'manual',3,
    '2026-11-01T00:00:00Z','2026-11-01T00:00:00Z');""")
con.commit()
con.close()
saved = cities.CITY_DATABASE_PATH
cities.CITY_DATABASE_PATH = old
cities.init_city_db()
cols = {r_[1] for r_ in sqlite3.connect(old).execute("PRAGMA table_info(city_aliases)")}
kept = cities.get_row("mohali")
cities.CITY_DATABASE_PATH = saved
chk("migration: old cities.db gets the new columns and keeps its rows",
    set(cities.NEW_COLUMNS) <= cols and kept and kept["city"] == "Mohali" and kept["hits"] == 3, (cols, kept))

# ---------------------------------------------------------------- config validation
for name, bad in [("no username", {}), ("country not 2 letters", {**CITY, "country": "IND"}),
                  ("min_population not a number", {**CITY, "min_population": "5000"}),
                  ("timeout out of range", {**CITY, "timeout": 100}),
                  ("state_names not strings", {**CITY, "state_names": {"A": 1}}),
                  ("empty field name", {**CITY, "state_field": " "}),
                  ("daily_report not bool", {**CITY, "daily_report": "yes"}),
                  ("daily_report_time 25:00", {**CITY, "daily_report_time": "25:00"}),
                  ("daily_report_time 5pm", {**CITY, "daily_report_time": "5pm"}),
                  ("unknown timezone", {**CITY, "timezone": "Mars/Base"}),
                  ("public_base_url not https", {**CITY, "public_base_url": "http://x.example"}),
                  ("link_expiry_days 0", {**CITY, "link_expiry_days": 0}),
                  ("link_expiry_days 31", {**CITY, "link_expiry_days": 31}),
                  ("link_secret too short", {**CITY, "link_secret": "short"}),
                  ("daily_report without public_base_url", {**CITY, "daily_report": True})]:
    write_cfg({**BASE, "city_lookup": bad})
    try:
        w._load_config_file()
        ok = False
    except RuntimeError:
        ok = True
    chk(f"config rejects: {name}", ok)
no_alert = {k: v for k, v in BASE.items() if k != "alert_email"}
write_cfg({**no_alert, "city_lookup": REPORT})
try:
    w._load_config_file()
    ok = False
except RuntimeError:
    ok = True
chk("config rejects: daily_report without alert_email", ok)
logs.clear()
write_cfg({**BASE, "city_lookup": {**REPORT, "fuzzy": True, "country": "", "min_population": 0}})
try:
    w._load_config_file()
    ok = True
except RuntimeError as e:
    ok = False
    print(e)
chk("config: 'fuzzy' only warns, config still loads", ok and any("fuzzy" in m for m in logs), logs)

print("\nall checks passed" if not FAILS else f"\n{len(FAILS)} FAILED: {FAILS}")
sys.exit(1 if FAILS else 0)
