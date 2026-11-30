"""City lookup: correct the lead's city and add its state and country, using GeoNames.

Matching is strict: a city is changed only when what the lead typed (after city_key()) is exactly
a name or an alternate name of a place GeoNames returns. There is no fuzzy matching, and GeoNames'
top result is never accepted on its own.

Every distinct spelling is looked up once and cached in cities.db (table city_aliases):
- resolved:  the matching places are all in one state -> corrected City, State and Country.
- ambiguous: places with population >= min_population exist in 2+ states -> corrected City and
             Country, State left alone.
- not_found: nothing matched exactly -> the payload is left as typed. The biggest place the
             searches returned is kept as a suggestion for the daily report.
- ignored:   set by hand: never map this spelling, never report it.
Rows set by hand (source 'manual': pins and ignores) always win and are never overwritten.

cities.db holds city spellings, their answers and counts only: no lead names, IDs or sources.

A lookup problem (network, GeoNames limit or account error, bad response) never blocks a lead:
the payload is sent as typed and nothing is cached, so the next lead with that city asks again.
"""
import logging
import re
import sqlite3
import threading
from contextlib import closing
from datetime import datetime, timedelta, timezone

import requests

from .config import CITY_DATABASE_PATH, city_settings
from .db import now_iso
from .security import redact

log = logging.getLogger("fb-leads")

RESOLVED, AMBIGUOUS, NOT_FOUND, IGNORED = "resolved", "ambiguous", "not_found", "ignored"
RESULTS = (RESOLVED, AMBIGUOUS, NOT_FOUND, IGNORED)
REPORTED_RESULTS = (NOT_FOUND, AMBIGUOUS)   # what the daily report lists
MIN_KEY_LENGTH = 3          # shorter input is not looked up
MAX_INPUT_LENGTH = 100
FULLTEXT_MAX_ROWS = 10
NOISE_WORDS = {"city", "dist", "distt", "district", "tehsil", "teh"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS city_aliases (
    alias TEXT PRIMARY KEY,
    result TEXT NOT NULL,
    city TEXT,
    state TEXT,
    country TEXT,
    geoname_id INTEGER,
    source TEXT NOT NULL,
    hits INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_city_aliases_result ON city_aliases(result);
CREATE TABLE IF NOT EXISTS city_meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
"""
# columns added after the first version; created on start when missing (old cities.db files)
NEW_COLUMNS = {
    "typed_example": "TEXT",
    "last_seen_at": "TEXT",
    "suggested_city": "TEXT",
    "suggested_state": "TEXT",
    "suggested_country": "TEXT",
    "suggested_geoname_id": "INTEGER",
    "suggested_population": "INTEGER",
    "reported_at": "TEXT",
}
NO_SUGGESTION = {"suggested_city": None, "suggested_state": None, "suggested_country": None,
                 "suggested_geoname_id": None, "suggested_population": None}


class Unavailable(Exception):
    """GeoNames could not answer: network error, HTTP error, limit reached or account problem."""


# ---------------------------------------------------------------- database
def city_db():
    conn = sqlite3.connect(CITY_DATABASE_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_city_db():
    with closing(city_db()) as conn:
        conn.executescript(SCHEMA)
        have = {r["name"] for r in conn.execute("PRAGMA table_info(city_aliases)")}
        for col, typ in NEW_COLUMNS.items():
            if col not in have:
                conn.execute(f"ALTER TABLE city_aliases ADD COLUMN {col} {typ}")


_stamp_lock = threading.Lock()
_last_stamp = [""]


def change_stamp():
    """updated_at for a changed answer: UTC with microseconds, strictly increasing in this process,
    so every change makes the one-click links issued before it stale."""
    with _stamp_lock:
        s = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        if s <= _last_stamp[0]:     # same microsecond (or clock step back): move past the last one
            last = datetime.strptime(_last_stamp[0], "%Y-%m-%dT%H:%M:%S.%fZ")
            s = (last + timedelta(microseconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        _last_stamp[0] = s
        return s


def city_key(text):
    """What a lead typed, reduced to a cache key: '  Ludhiana City, 141001 ' -> 'ludhiana'.

    Case, digits (pincodes), punctuation and words like 'city' or 'distt' are ignored.
    """
    s = re.sub(r"[\d_]+", " ", str(text)[:MAX_INPUT_LENGTH].lower())
    s = re.sub(r"[^\w\s]", " ", s)
    return " ".join(w for w in s.split() if w not in NOISE_WORDS)


def get_row(key):
    with closing(city_db()) as conn:
        row = conn.execute("SELECT * FROM city_aliases WHERE alias=?", (key,)).fetchone()
    return dict(row) if row else None


# ---------------------------------------------------------------- GeoNames
def _search(s, **params):
    """One GeoNames searchJSON call; returns the list of places. Raises Unavailable.

    No isNameRequired: GeoNames rejects it with name_equals (error 14) and with q it drops matches
    found through alternate names (chd -> Chandigarh). The exact-name check in _ask_geonames()
    does that job instead.
    """
    query = {"username": s["geonames_username"], "featureClass": "P", "maxRows": 20, "style": "FULL",
             "orderby": "population", **params}
    if s["country"]:
        query["country"] = s["country"]
    try:
        r = requests.get(s["base_url"] + "/searchJSON", params=query, timeout=s["timeout"])
        j = r.json()
    except (requests.RequestException, ValueError) as e:
        raise Unavailable(f"GeoNames request failed: {e}")
    if r.status_code >= 400 or not isinstance(j, dict):
        raise Unavailable(f"GeoNames HTTP {r.status_code}")
    if "status" in j:        # GeoNames reports errors (bad account, limits, overload) this way
        st = j["status"] if isinstance(j["status"], dict) else {}
        raise Unavailable(f"GeoNames error {st.get('value')}: {st.get('message')}")
    places = j.get("geonames")
    if not isinstance(places, list):
        return []
    return [p for p in places if isinstance(p, dict) and p.get("name")]


def _population(place):
    try:
        return int(place.get("population") or 0)
    except (TypeError, ValueError):
        return 0


def _names(place):
    """Every name a place is known by (main, ASCII, toponym and alternate names), as cache keys.

    asciiName matters: GeoNames often spells the main name with accents (Aurangābād) and gives
    the plain spelling only there.
    """
    names = {city_key(place.get(k) or "") for k in ("name", "asciiName", "toponymName")}
    for alt in place.get("alternateNames") or []:
        if isinstance(alt, dict) and alt.get("name"):
            names.add(city_key(alt["name"]))
    names.discard("")
    return names


def _plain_name(place):
    """The name ERPNext gets: GeoNames' plain-letter spelling (Patiala, not Patiāla) when it has one."""
    return place.get("asciiName") or place["name"]


def _suggestion(place):
    if not place:
        return dict(NO_SUGGESTION)
    return {"suggested_city": _plain_name(place), "suggested_state": place.get("adminName1") or "",
            "suggested_country": place.get("countryName") or "",
            "suggested_geoname_id": place.get("geonameId"), "suggested_population": _population(place)}


def _decide(places, min_population):
    """Places whose names exactly match the typed city -> resolved or ambiguous."""
    big = [p for p in places if _population(p) >= min_population]
    pool = sorted(big or places, key=_population, reverse=True)
    best = pool[0]
    states = {(p.get("countryCode"), p.get("adminName1") or "") for p in pool}
    countries = {p.get("countryCode") for p in pool}
    country = (best.get("countryName") or "") if len(countries) == 1 else ""
    if len(states) == 1:
        return {"result": RESOLVED, "city": _plain_name(best), "state": best.get("adminName1") or "",
                "country": country, "geoname_id": best.get("geonameId"), **NO_SUGGESTION}
    # the largest candidate is the suggestion the report offers
    return {"result": AMBIGUOUS, "city": _plain_name(best), "state": "", "country": country, "geoname_id": None,
            **_suggestion(best)}


def _ask_geonames(key, s):
    """Exact name, then full-text search (finds alternate names such as CHD); both kept only when
    the typed key is exactly one of the place's names. Raises Unavailable."""
    first = _search(s, name_equals=key)
    kept = [p for p in first if key in _names(p)]
    second = []
    if not kept:
        second = _search(s, q=key, maxRows=FULLTEXT_MAX_ROWS)
        kept = [p for p in second if key in _names(p)]
    if kept:
        return _decide(kept, s["min_population"])
    seen = first + second
    best = max(seen, key=_population) if seen else None
    return {"result": NOT_FOUND, "city": None, "state": None, "country": None, "geoname_id": None,
            **_suggestion(best)}


# ---------------------------------------------------------------- lookup
def lookup(text, s, count=True):
    """The cached or fresh answer for what a lead typed, or None if the text is too short to look up.

    count=True records a new lead for this spelling (hits, last_seen_at, typed_example); pass False
    for retries and requeues of a lead that was already counted. Counting never changes updated_at.
    Raises Unavailable when GeoNames has to be asked and cannot answer (nothing is cached then).
    """
    key = city_key(text)
    if len(key) < MIN_KEY_LENGTH:
        return None
    typed = str(text).strip()[:MAX_INPUT_LENGTH]
    with closing(city_db()) as conn:
        row = conn.execute("SELECT * FROM city_aliases WHERE alias=?", (key,)).fetchone()
        if row:
            if count:
                conn.execute("UPDATE city_aliases SET hits=hits+1, last_seen_at=?, typed_example=? WHERE alias=?",
                             (now_iso(), typed, key))
            return dict(row)
    found = _ask_geonames(key, s)
    now = now_iso()
    with closing(city_db()) as conn:
        # another thread (or a manual entry) may have added it meanwhile: keep that answer
        conn.execute(
            "INSERT INTO city_aliases(alias,result,city,state,country,geoname_id,source,hits,created_at,updated_at,"
            "typed_example,last_seen_at,suggested_city,suggested_state,suggested_country,suggested_geoname_id,"
            "suggested_population) VALUES(?,?,?,?,?,?,'geonames',?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(alias) DO UPDATE SET hits=hits+excluded.hits, "
            "last_seen_at=COALESCE(excluded.last_seen_at, last_seen_at), typed_example=excluded.typed_example",
            (key, found["result"], found["city"], found["state"], found["country"], found["geoname_id"],
             1 if count else 0, now, change_stamp(), typed, now if count else None,
             found["suggested_city"], found["suggested_state"], found["suggested_country"],
             found["suggested_geoname_id"], found["suggested_population"]))
        row = conn.execute("SELECT * FROM city_aliases WHERE alias=?", (key,)).fetchone()
    log.info("city lookup: %r -> %s (%s, %s, %s)", key, row["result"], row["city"], row["state"], row["country"])
    return dict(row)


def enrich_payload(payload, cfg, lead_id="", count=True):
    """Correct the city and add state/country in the payload, in place. Returns the result or None.

    count: True on the lead's first attempt ever, so 'hits' counts leads rather than attempts.
    Never raises: any problem leaves the payload as it was.
    """
    s = city_settings(cfg)
    if not s:
        return None
    typed = payload.get(s["city_field"])
    if not isinstance(typed, str) or not typed.strip():
        return None
    try:
        found = lookup(typed, s, count)
    except Unavailable as e:
        log.warning("lead %s: city lookup skipped, sent as typed (%s)", lead_id, redact(e, 300))
        return None
    except Exception as e:      # e.g. cities.db locked or unwritable
        log.warning("lead %s: city lookup failed, sent as typed (%s)", lead_id, redact(repr(e), 300))
        return None
    if not found:
        return None
    if found["result"] in (RESOLVED, AMBIGUOUS):
        if found["city"]:
            payload[s["city_field"]] = found["city"]
        if found["result"] == RESOLVED and found["state"]:
            payload[s["state_field"]] = s["state_names"].get(found["state"], found["state"])
        if found["country"]:
            payload[s["country_field"]] = found["country"]
    return found["result"]


# ---------------------------------------------------------------- changes by hand (admin API, email links)
def list_aliases(result=None, limit=50, offset=0):
    where, args = ("WHERE result=?", [result]) if result else ("", [])
    with closing(city_db()) as conn:
        counts = {r: 0 for r in RESULTS}
        for row in conn.execute("SELECT result, COUNT(*) c FROM city_aliases GROUP BY result"):
            counts[row["result"]] = row["c"]
        total = conn.execute(f"SELECT COUNT(*) c FROM city_aliases {where}", args).fetchone()["c"]
        rows = conn.execute(f"SELECT * FROM city_aliases {where} ORDER BY hits DESC, alias LIMIT ? OFFSET ?",
                            args + [limit, offset]).fetchall()
    return {"counts": counts, "total": total, "limit": limit, "offset": offset, "aliases": [dict(r) for r in rows]}


def _set_by_hand(text, result, city, state, country):
    key = city_key(text)
    if len(key) < MIN_KEY_LENGTH:
        return None
    now = now_iso()
    with closing(city_db()) as conn:
        conn.execute(
            "INSERT INTO city_aliases(alias,result,city,state,country,geoname_id,source,hits,created_at,updated_at) "
            "VALUES(?,?,?,?,?,NULL,'manual',0,?,?) ON CONFLICT(alias) DO UPDATE SET result=excluded.result, "
            "city=excluded.city, state=excluded.state, country=excluded.country, geoname_id=NULL, "
            "source='manual', updated_at=excluded.updated_at",
            (key, result, city, state, country, now, change_stamp()))
        return dict(conn.execute("SELECT * FROM city_aliases WHERE alias=?", (key,)).fetchone())


def set_manual(text, city, state="", country=""):
    """Pin what leads type (text) to a city by hand. Returns the stored row, or None if text is too short."""
    return _set_by_hand(text, RESOLVED, city, state, country)


def ignore(text):
    """Never map this spelling: future leads are sent as typed and it is never reported."""
    return _set_by_hand(text, IGNORED, None, None, None)


def forget(text):
    """Remove a cached answer (or an ignore) so the next lead asks GeoNames again."""
    with closing(city_db()) as conn:
        return conn.execute("DELETE FROM city_aliases WHERE alias=?", (city_key(text),)).rowcount > 0
