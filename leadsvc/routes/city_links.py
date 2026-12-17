"""One-click links from the daily city email: /webhook/city-link (public; the signed token is the key).

GET only shows a confirmation page and changes nothing, because email security scanners open links
by themselves. The action is applied by the POST that the page's button sends.
"""
import html
import logging
import threading
import time
from collections import deque

from flask import Blueprint, Response, request

from .. import cities
from .. import city_report
from ..config import city_settings, get_config

log = logging.getLogger("fb-leads")
bp = Blueprint("city_links", __name__)

RATE_LIMIT = 30             # requests per client IP ...
RATE_WINDOW = 60            # ... per this many seconds
MAX_FIELD = 100
HEADERS = {
    "Cache-Control": "no-store",
    "X-Robots-Tag": "noindex",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'",
    "X-Content-Type-Options": "nosniff",
}
STYLE = ("body{font-family:system-ui,sans-serif;margin:0;padding:16px;background:#f6f6f4;color:#222}"
         "main{max-width:480px;margin:auto;background:#fff;border-radius:8px;padding:20px}"
         "h1{font-size:1.2rem;margin-top:0}label{display:block;margin:12px 0 4px}"
         "input[type=text]{width:100%;box-sizing:border-box;padding:8px;font-size:1rem}"
         "button{margin-top:16px;padding:10px 18px;font-size:1rem;border:0;border-radius:6px;"
         "background:#1d4ed8;color:#fff}.muted{color:#666}.err{color:#b91c1c}")

_recent = {}
_rate_lock = threading.Lock()
e = html.escape


def _client_ip():
    # nginx sets X-Real-IP; a client cannot forge it through nginx. Without a proxy: the socket address.
    return (request.headers.get("X-Real-IP") or request.remote_addr or "?").strip()


def _rate_limited():
    now, ip = time.monotonic(), _client_ip()
    with _rate_lock:
        if len(_recent) > 10000:                # keep memory bounded
            _recent.clear()
        q = _recent.setdefault(ip, deque())
        while q and q[0] <= now - RATE_WINDOW:
            q.popleft()
        if len(q) >= RATE_LIMIT:
            return True
        q.append(now)
        return False


def _page(title, body, status=200):
    doc = (f'<!doctype html><html lang="en"><head><meta charset="utf-8">'
           f'<meta name="viewport" content="width=device-width,initial-scale=1"><title>{e(title)}</title>'
           f"<style>{STYLE}</style></head><body><main><h1>{e(title)}</h1>{body}</main></body></html>")
    resp = Response(doc, status=status, mimetype="text/html")
    resp.headers.update(HEADERS)
    return resp


def _current(row):
    """What happens to this spelling today, in words."""
    if not row:
        return "not looked up yet"
    by_hand = " (set by hand)" if row["source"] == "manual" else ""
    if row["result"] == cities.IGNORED:
        return "ignored: sent as typed" + by_hand
    if row["result"] == cities.RESOLVED:
        return "mapped to " + city_report.place_text(row["city"], row["state"], row["country"]) + by_hand
    if row["result"] == cities.AMBIGUOUS:
        return ("in more than one state: sent as " + city_report.place_text(row["city"], '', row["country"])
                + ", without a state" + by_hand)
    return "not matched: sent as typed" + by_hand


def _already_done(p, row):
    if not row:
        return False
    if p["a"] == "ignore":
        return row["result"] == cities.IGNORED
    if p["a"] == "map_suggested":
        return (row["source"] == "manual" and row["result"] == cities.RESOLVED
                and (row["city"], row["state"] or "", row["country"] or "") == (p["c"], p["s"], p["n"]))
    return False


def _check(require_form=False):
    """Common checks. Returns (payload, row, None) or (None, None, error response)."""
    if _rate_limited():
        return None, None, _page("Too many requests", "<p>Please wait a minute and try again.</p>", 429)
    cfg = get_config()
    if not city_settings(cfg):
        return None, None, _page("Not available", "<p>The city lookup is switched off.</p>", 404)
    token = (request.form if require_form else request.args).get("t", "")
    try:
        p = city_report.read_token(cfg, token)
    except city_report.LinkError as err:
        title = "Link expired" if err.status == 410 else "Invalid link"
        return None, None, _page(title, f"<p>{e(err.message)}</p>", err.status)
    row = cities.get_row(p["k"])
    if (row["updated_at"] if row else "") != p["u"]:
        if _already_done(p, row):
            return None, None, _page("Already done",
                                     f"<p>&ldquo;{e(p['k'])}&rdquo; is {e(_current(row))}.</p>"
                                     "<p class=muted>Leads already in ERPNext are unchanged.</p>")
        return None, None, _page(
            "This link is out of date",
            f"<p>&ldquo;{e(p['k'])}&rdquo; was changed after the email was sent, so this link no longer "
            f"applies. It is now {e(_current(row))}.</p>"
            "<p class=muted>Use a link from a newer email, or the admin API.</p>", 409)
    return p, row, None


def _form(p, inner, button, error=""):
    err = f'<p class="err">{e(error)}</p>' if error else ""
    return (f'{err}<form method="post" action="city-link">'
            f'<input type="hidden" name="t" value="{e(request.values.get("t", ""))}">'
            f"{inner}<button type=\"submit\">{e(button)}</button></form>")


def _other_form(p, row, error="", values=None):
    v = values or {"city": "", "state": "", "country": "India"}
    inner = (f'<label for="city">City (required)</label><input type="text" id="city" name="city" '
             f'maxlength="{MAX_FIELD}" required value="{e(v["city"])}">'
             f'<label for="state">State</label><input type="text" id="state" name="state" '
             f'maxlength="{MAX_FIELD}" value="{e(v["state"])}">'
             f'<label for="country">Country</label><input type="text" id="country" name="country" '
             f'maxlength="{MAX_FIELD}" value="{e(v["country"])}">')
    body = (f"<p>Map &ldquo;{e(p['k'])}&rdquo; to a city for future leads.</p>"
            f"<p class=muted>Now: {e(_current(row))}.</p>" + _form(p, inner, "Save", error))
    return _page("Map to another city", body, 400 if error else 200)


@bp.get("/webhook/city-link")
def city_link_page():
    p, row, err = _check()
    if err:
        return err
    now = f"<p class=muted>Now: {e(_current(row))}.</p>"
    if p["a"] == "map_suggested":
        target = city_report.place_text(p["c"], p["s"], p["n"])
        return _page("Map city", f"<p>Map &ldquo;{e(p['k'])}&rdquo; to <b>{e(target)}</b> for future leads?</p>"
                     + now + _form(p, "", "Confirm"))
    if p["a"] == "ignore":
        return _page("Ignore city", f"<p>Never map &ldquo;{e(p['k'])}&rdquo;: send it as typed and stop "
                     "listing it?</p>" + now + _form(p, "", "Confirm"))
    return _other_form(p, row)


@bp.post("/webhook/city-link")
def city_link_apply():
    p, row, err = _check(require_form=True)
    if err:
        return err
    if p["a"] == "map_suggested":
        city, state, country = p["c"], p["s"], p["n"]
    elif p["a"] == "map_other":
        vals = {k: request.form.get(k, "").strip() for k in ("city", "state", "country")}
        if not vals["city"] or any(len(v) > MAX_FIELD for v in vals.values()):
            return _other_form(p, row, f"Enter a city (each field at most {MAX_FIELD} characters).", vals)
        city, state, country = vals["city"], vals["state"], vals["country"]
    else:
        cities.ignore(p["k"])
        log.info("city link: %r ignored", p["k"])
        return _page("Done", f"<p>Done: &ldquo;{e(p['k'])}&rdquo; will be sent as typed and no longer "
                     "listed.</p><p class=muted>Leads already in ERPNext are unchanged.</p>")
    cities.set_manual(p["k"], city, state, country)
    log.info("city link: %r mapped to %s (%s)", p["k"], city, ", ".join(x for x in (state, country) if x))
    return _page("Done", f"<p>Done: &ldquo;{e(p['k'])}&rdquo; &rarr; "
                 f"{e(city_report.place_text(city, state, country))}.</p>"
                 "<p class=muted>Leads already in ERPNext are unchanged.</p>")
