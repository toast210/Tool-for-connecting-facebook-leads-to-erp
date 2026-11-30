"""Daily email listing city spellings that did not match (or matched several states), with signed
one-click links to map or ignore them.

Scheduling runs inside the worker's maintenance(): no cron and no extra process. Every worker
thread calls maybe_send_report(); a claim in cities.db (table city_meta, BEGIN IMMEDIATE) makes
sure only one of them sends, once per local day. The email itself is sent in a short-lived
background thread so lead processing never waits for the mail server.

Links carry a signed token: base64url(json) + "." + base64url(HMAC-SHA256(secret, base64url(json))).
The token holds the row's updated_at, so any later change to that spelling makes the link stale.
"""
import base64
import hashlib
import hmac
import html
import json
import logging
import threading
from contextlib import closing
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from . import cities
from .alerts import send_email
from .config import city_settings, get_config
from .db import iso, parse_iso
from .security import redact

log = logging.getLogger("fb-leads")

ACTIONS = ("map_suggested", "map_other", "ignore")
NEW_LIMIT = 100             # items in the "New" section
WAITING_LIMIT = 50          # items in "Still waiting"
WAITING_DAYS = 30           # "Still waiting" = reported before and seen within this many days
RETRY_MINUTES = 15          # after a failed send
BUSY_MINUTES = 10           # a send claim older than this is treated as abandoned (crash mid-send)
INTRO = ("Leads with these cities were sent to ERPNext as typed. "
         "Choose an action; it applies to future leads only.")


def clock():
    """Current UTC time. Tests replace this to control the schedule."""
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------- signed links
class LinkError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status, self.message = status, message


def _b64(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _unb64(text):
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _secret(cfg):
    own = (cfg.get("city_lookup") or {}).get("link_secret")
    if own:
        return own.encode()
    # derived from the admin key: rotating admin_api_key invalidates every old link
    return hmac.new(cfg["admin_api_key"].encode(), b"city-link-v1", hashlib.sha256).digest()


def _sign(cfg, body):
    return _b64(hmac.new(_secret(cfg), body.encode(), hashlib.sha256).digest())


def make_token(cfg, action, row, expires_at):
    payload = {"v": 1, "a": action, "k": row["alias"], "u": row.get("updated_at") or "", "exp": int(expires_at)}
    if action == "map_suggested":
        payload.update(c=row["suggested_city"], s=row.get("suggested_state") or "",
                       n=row.get("suggested_country") or "")
    body = _b64(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode())
    return body + "." + _sign(cfg, body)


def read_token(cfg, token, now=None):
    """The verified payload of a link token. Raises LinkError(400 invalid / 410 expired)."""
    invalid = LinkError(400, "This link is not valid. Open it exactly as it appears in the email.")
    if not isinstance(token, str) or token.count(".") != 1 or len(token) > 2000:
        raise invalid
    body, sig = token.split(".")
    if not hmac.compare_digest(_sign(cfg, body).encode(), sig.encode()):
        raise invalid
    try:
        p = json.loads(_unb64(body))
    except ValueError:
        raise invalid
    ok = (isinstance(p, dict) and p.get("v") == 1 and p.get("a") in ACTIONS
          and isinstance(p.get("k"), str) and len(p["k"]) >= cities.MIN_KEY_LENGTH
          and cities.city_key(p["k"]) == p["k"] and isinstance(p.get("u"), str)
          and isinstance(p.get("exp"), int) and not isinstance(p.get("exp"), bool))
    if ok and p["a"] == "map_suggested":
        ok = (isinstance(p.get("c"), str) and p["c"].strip() != ""
              and isinstance(p.get("s"), str) and isinstance(p.get("n"), str))
    if not ok:
        raise invalid
    if (now or clock()).timestamp() > p["exp"]:
        raise LinkError(410, "This link has expired. Use the admin API instead: "
                             "POST /admin/cities to map a spelling, POST /admin/cities/ignore to ignore it.")
    return p


def link_url(s, token):
    return f"{s['public_base_url']}/webhook/city-link?t={token}"


# ---------------------------------------------------------------- report content
def place_text(city, state, country):
    return ", ".join(x for x in (city, state, country) if x)


def _suggestion_text(row):
    if not row.get("suggested_city"):
        return "no suggestion"
    pop = row.get("suggested_population")
    where = place_text(row["suggested_city"], row.get("suggested_state"), row.get("suggested_country"))
    return f"{where} (pop. {pop:,})" if pop else where


def _day(stamp, tz):
    """'2026-11-30T11:30:00Z' -> '30 Nov 2026' in the report's time zone."""
    if not stamp:
        return "-"
    return parse_iso(stamp[:19] + "Z").astimezone(tz).strftime("%d %b %Y").lstrip("0")


def _items(now):
    since = iso(now - timedelta(days=WAITING_DAYS))
    base = "FROM city_aliases WHERE result IN (?,?) AND source='geonames'"
    args = list(cities.REPORTED_RESULTS)
    with closing(cities.city_db()) as conn:
        new_total = conn.execute(f"SELECT COUNT(*) c {base} AND reported_at IS NULL", args).fetchone()["c"]
        new = conn.execute(f"SELECT * {base} AND reported_at IS NULL ORDER BY hits DESC, alias LIMIT ?",
                           args + [NEW_LIMIT]).fetchall()
        wait = f"{base} AND reported_at IS NOT NULL AND COALESCE(last_seen_at, created_at) >= ?"
        waiting_total = conn.execute(f"SELECT COUNT(*) c {wait}", args + [since]).fetchone()["c"]
        waiting = conn.execute(f"SELECT * {wait} ORDER BY hits DESC, alias LIMIT ?",
                               args + [since, WAITING_LIMIT]).fetchall()
    return [dict(r) for r in new], new_total, [dict(r) for r in waiting], waiting_total


def build_report(cfg, now=None):
    """Everything the daily email needs. Raises RuntimeError if the links cannot be built."""
    s = city_settings(cfg)
    if not s:
        raise RuntimeError("city_lookup is not configured")
    if not s["public_base_url"]:
        raise RuntimeError("city_lookup.public_base_url is required to build the links")
    now = now or clock()
    tz = ZoneInfo(s["timezone"])
    expires = now + timedelta(days=s["link_expiry_days"])
    new, new_total, waiting, waiting_total = _items(now)

    def links(row):
        out = []
        if row.get("suggested_city"):
            out.append((f"Map to {row['suggested_city']}", "map_suggested"))
        out += [("Map to another city", "map_other"), ("Ignore", "ignore")]
        return [(label, link_url(s, make_token(cfg, action, row, expires.timestamp()))) for label, action in out]

    for row in new + waiting:
        row["links"] = links(row)
        row["suggestion"] = _suggestion_text(row)
        row["first_seen"] = _day(row["created_at"], tz)
        row["last_seen"] = _day(row.get("last_seen_at") or row["created_at"], tz)

    today = now.astimezone(tz).strftime("%d %b %Y").lstrip("0")
    noun = "city" if new_total == 1 else "cities"
    subject = f"{new_total} new unmatched {noun} - {today}"
    prefix = (cfg.get("alert_email") or {}).get("subject_prefix", "[FB Leads]")
    expires_day = expires.astimezone(tz).strftime("%d %b %Y").lstrip("0")
    leads = lambda n: f"{n} lead" + ("" if n == 1 else "s")  # noqa: E731

    # ---- plain text
    t = [INTRO, "", f"NEW ({new_total})", ""]
    for i, r in enumerate(new, 1):
        t.append(f"{i}. \"{r['typed_example'] or r['alias']}\" - {leads(r['hits'])}, "
                 f"first seen {r['first_seen']}, last seen {r['last_seen']}")
        t.append(f"   Suggestion: {r['suggestion']}")
        if r["result"] == cities.AMBIGUOUS:
            t.append("   Note: exists in more than one state.")
        t += [f"   {label}: {url}" for label, url in r["links"]]
        t.append("")
    if new_total > len(new):
        t += [f"... and {new_total - len(new)} more (they will be listed in the next emails).", ""]
    if waiting:
        t += [f"STILL WAITING ({waiting_total})", ""]
        for r in waiting:
            t.append(f"- \"{r['typed_example'] or r['alias']}\" - {leads(r['hits'])}")
            t += [f"  {label}: {url}" for label, url in r["links"]]
        if waiting_total > len(waiting):
            t.append(f"... and {waiting_total - len(waiting)} more.")
        t.append("")
    t += [f"These links expire on {expires_day}. You can do the same with the admin API:",
          '  POST /admin/cities         {"alias": "<spelling>", "city": "...", "state": "...", "country": "..."}',
          '  POST /admin/cities/ignore  {"alias": "<spelling>"}']
    text = "\n".join(t) + "\n"

    # ---- HTML (everything a lead typed is escaped)
    e = html.escape

    def link_html(r):
        return " &middot; ".join(f'<a href="{e(url)}">{e(label)}</a>' for label, url in r["links"])

    h = [f"<p>{e(INTRO)}</p>", f"<h2>New ({new_total})</h2>"]
    for r in new:
        h.append(f'<div style="margin:0 0 16px"><b>&ldquo;{e(r["typed_example"] or r["alias"])}&rdquo;</b> '
                 f'&mdash; {leads(r["hits"])}, first seen {e(r["first_seen"])}, last seen {e(r["last_seen"])}<br>'
                 f'Suggestion: {e(r["suggestion"])}<br>'
                 + ("<i>Exists in more than one state.</i><br>" if r["result"] == cities.AMBIGUOUS else "")
                 + link_html(r) + "</div>")
    if new_total > len(new):
        h.append(f"<p>&hellip; and {new_total - len(new)} more (they will be listed in the next emails).</p>")
    if waiting:
        h.append(f"<h2>Still waiting ({waiting_total})</h2><ul>")
        h += [f'<li>&ldquo;{e(r["typed_example"] or r["alias"])}&rdquo; &mdash; {leads(r["hits"])}: '
              f'{link_html(r)}</li>' for r in waiting]
        h.append("</ul>")
        if waiting_total > len(waiting):
            h.append(f"<p>&hellip; and {waiting_total - len(waiting)} more.</p>")
    h.append(f"<p style=\"color:#666\">These links expire on {e(expires_day)}. You can do the same with the "
             "admin API: <code>POST /admin/cities</code> and <code>POST /admin/cities/ignore</code>.</p>")
    page = "<!doctype html><html><body style=\"font-family:sans-serif\">" + "\n".join(h) + "</body></html>"

    return {"subject": subject, "full_subject": f"{prefix} {subject}".strip(), "text": text, "html": page,
            "new": new, "new_total": new_total, "waiting": waiting, "waiting_total": waiting_total,
            "expires": iso(expires)}


def mark_reported(keys, now):
    if not keys:
        return
    with closing(cities.city_db()) as conn:
        conn.executemany("UPDATE city_aliases SET reported_at=? WHERE alias=? AND reported_at IS NULL",
                         [(iso(now), k) for k in keys])


# ---------------------------------------------------------------- schedule
def _set_meta(conn, **values):
    for k, v in values.items():
        conn.execute("INSERT INTO city_meta(key,value) VALUES(?,?) "
                     "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (k, v))


def _try_claim(today, now):
    """Atomically take today's send. Only one thread (or process) gets True."""
    with closing(cities.city_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            meta = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM city_meta")}
            kind, _, when = (meta.get("report_claim") or "").partition("|")
            busy = kind == "busy" and now < parse_iso(when) + timedelta(minutes=BUSY_MINUTES)
            waiting = kind == "retry" and now < parse_iso(when)
            if meta.get("last_report_day") == today or busy or waiting:
                conn.execute("COMMIT")
                return False
            _set_meta(conn, report_claim=f"busy|{iso(now)}")
            conn.execute("COMMIT")
            return True
        except Exception:
            conn.execute("ROLLBACK")
            raise


def _finish(today=None, retry_at=None):
    with closing(cities.city_db()) as conn:
        if retry_at:
            _set_meta(conn, report_claim=f"retry|{iso(retry_at)}")
        else:
            _set_meta(conn, last_report_day=today, report_claim="")


def maybe_send_report(cfg=None, background=True):
    """Called from maintenance(). Sends the day's report once, at or after daily_report_time.

    Returns None (nothing to do now), "nothing_new", or the background thread sending the email
    (or "sent"/"failed" when background=False).
    """
    cfg = cfg or get_config()
    s = city_settings(cfg)
    if not s or not s["daily_report"]:
        return None
    now = clock()
    local = now.astimezone(ZoneInfo(s["timezone"]))
    hh, mm = (int(x) for x in s["daily_report_time"].split(":"))
    if (local.hour, local.minute) < (hh, mm):
        return None
    today = local.date().isoformat()
    if not _try_claim(today, now):
        return None
    try:
        report = build_report(cfg, now)
    except Exception as e:
        log.warning("city report could not be built, retrying in %d min: %s", RETRY_MINUTES, redact(repr(e), 300))
        _finish(retry_at=now + timedelta(minutes=RETRY_MINUTES))
        return None
    if not report["new"]:
        _finish(today)
        log.info("city report: no new unmatched cities today, nothing sent")
        return "nothing_new"

    def send():
        try:
            ok, why = send_email(cfg, report["subject"], report["text"], report["html"])
        except Exception as e:
            ok, why = False, repr(e)
        if ok:
            mark_reported([r["alias"] for r in report["new"]], now)
            _finish(today)
            log.info("city report sent: %d new, %d still waiting", report["new_total"], report["waiting_total"])
            return "sent"
        _finish(retry_at=clock() + timedelta(minutes=RETRY_MINUTES))
        log.warning("city report email failed, retrying in %d min: %s", RETRY_MINUTES, redact(why, 300))
        return "failed"

    if not background:
        return send()
    th = threading.Thread(target=send, name="city-report", daemon=True)
    th.start()
    return th


def send_report_now(cfg, dry_run=True):
    """Admin API: build the report and either return it (dry run) or send it at once and mark the
    new items reported. Does not change the daily schedule."""
    now = clock()
    report = build_report(cfg, now)

    def brief(r):
        return {k: r.get(k) for k in ("alias", "typed_example", "result", "hits", "first_seen", "last_seen",
                                      "suggestion", "suggested_city", "suggested_state", "suggested_country")}
    out = {"dry_run": dry_run, "subject": report["full_subject"], "new_total": report["new_total"],
           "waiting_total": report["waiting_total"], "new": [brief(r) for r in report["new"]],
           "waiting": [brief(r) for r in report["waiting"]], "text": report["text"]}
    if dry_run:
        return out
    if not report["new"] and not report["waiting"]:
        out.update(sent=False, error="nothing to report")
        return out
    ok, why = send_email(cfg, report["subject"], report["text"], report["html"])
    if ok:
        mark_reported([r["alias"] for r in report["new"]], now)
    out.update(sent=ok, error=why)
    return out
