# Spec: strict city matching + daily "unmatched cities" email with one-click links

**For:** the coding agent working in this repository.
**Status:** decisions are final (agreed with the owner). Implement exactly this; ask before changing any decision in section 1.

---

## 0. Context

The service (`webhook.py` + package `leadsvc/`) receives Facebook Lead Ads and website form leads, queues them in SQLite (`leads.db`) and sends each one to ERPNext. `leadsvc/cities.py` already corrects the lead's `City` and adds `State` and `Country` using GeoNames, caching every distinct spelling in `cities.db` (table `city_aliases`). It is switched on by a `city_lookup` section in `credentials.json`.

Problems with the current matching:

- Abbreviations such as `ldh` (Ludhiana) are never resolved.
- The fuzzy step can "correct" short input to the wrong town (`ldh` → `Lodha, Uttar Pradesh` passes the 0.75 similarity check).
- Nobody is told which cities did not match.

## 1. Decisions (final)

1. **Strict matching.** A city is changed only when what the lead typed is exactly a name **or an alternate name** of the place GeoNames returns (after the existing `city_key()` normalisation). GeoNames' full-text search (`q=`) is used as a second step, because it finds places through alternate names such as `CHD` for Chandigarh. Its top result is **never** accepted on its own.
2. **No fuzzy matching at all.** Remove the fuzzy step.
3. **Unmatched cities never hold up a lead.** The lead is sent at once with the city exactly as typed.
4. **One email per day at 17:00 IST** (`Asia/Kolkata`), to the same recipients as the failure alerts (`alert_email.to`). It lists unmatched (and ambiguous) spellings with one-click actions. It is sent only on days with at least one **new** item.
5. **One-click links** in the email, usable from any device (no office IP or admin key needed). The links are signed and expire after 7 days. Actions:
   - **Map to suggestion**: map the spelling to GeoNames' best guess.
   - **Map to another city**: the owner types the city, state and country.
   - **Ignore**: never map this spelling. Future leads send it as typed, and it is never listed again.
6. **Leads already in ERPNext are never changed.** A new mapping applies only to leads processed after it is saved: new leads, and leads still pending or dead when they are retried or requeued. Leads with status `done` are never re-sent or updated.
7. **No personal or lead data in `cities.db`.** It holds only city spellings, their answers and counts: no lead names, lead IDs or lead sources. The email therefore shows no example lead.
8. **Suggestions cost no extra GeoNames calls.** The suggestion is taken from results the two normal searches already returned. No fuzzy or extra search is ever made for a suggestion.
9. **Old links go stale.** Each link carries the row's `updated_at`; once the spelling is mapped, ignored or forgotten, older links show "out of date" instead of acting.
10. **The daily email never pauses lead processing.** `maintenance()` only decides and claims; the email is sent in a short-lived background thread (as alert emails already are).

## 2. Where things are today (read these first)

| File | Relevant parts |
|---|---|
| `leadsvc/cities.py` | `city_key()`, `_search()`, `_names()`, `_decide()`, `_ask_geonames()` (name_equals → name → fuzzy), `lookup()`, `enrich_payload()`, admin helpers `list_aliases()`, `set_manual()`, `forget()`; results `resolved`, `ambiguous`, `not_found`; `MIN_KEY_LENGTH = 3` |
| `leadsvc/config.py` | `CITY_LOOKUP_DEFAULTS`, `validate_city_cfg()`, `city_settings()`, `CITY_DATABASE_PATH` |
| `leadsvc/worker.py` | `process_lead()` calls `enrich_payload(payload, cfg, lid)`; `maintenance()` runs about every 60 s from **each** worker thread |
| `leadsvc/alerts.py` | `send_email(cfg, subject, body)`: plain text, uses `alert_email` |
| `leadsvc/routes/admin.py` | `GET/POST /admin/cities`, `DELETE /admin/cities/<alias>` |
| `leadsvc/security.py` | `redact()`, `_known_secrets()`, `admin_required` |
| `city_test.py` | existing city tests (mock GeoNames server); extend these |

nginx on the server forwards **only** `/webhook/*`, `/health` and `/admin/*` (the last only from office IPs). So the public link endpoint **must live under `/webhook/`**; no nginx change is needed then.

## 3. Matching rules (strict)

For each lead with a non-empty city field (`city_settings()["city_field"]`, default `City`):

1. `key = city_key(typed)`. If `len(key) < MIN_KEY_LENGTH`, do nothing (no lookup, no report), as now.
2. **Cache hit** (row in `city_aliases` for `key`):
   - `resolved` (from GeoNames or manual): apply City, State and Country as now.
   - `ambiguous`: apply City and Country, leave State, as now.
   - `not_found`: leave the payload unchanged.
   - `ignored`: leave the payload unchanged.

   In every case, update the usage fields (section 4: `hits`, `last_seen_at`, `typed_example`).
3. **Cache miss**: ask GeoNames:
   1. `name_equals=key` (existing `_search` defaults: `featureClass=P`, `style=FULL`, `country`, `isNameRequired`, `orderby=population`). Keep only places where `key in _names(place)`.
   2. If none: `q=key` with the same defaults and `maxRows=10`. Keep only places where `key in _names(place)`.
   3. If any places were kept: `_decide(kept, min_population)` → `resolved` or `ambiguous` (unchanged logic).
   4. If none were kept: result `not_found`. Store a **suggestion** for the email: from all places returned by both searches, the one with the largest population. Store none if both searches returned nothing.
   5. Remove the existing `name=` search and the fuzzy step. Remove `FUZZINESS`, `MIN_FUZZY_SIMILARITY` and the `difflib` import.
4. A GeoNames failure (`Unavailable`) behaves as now: send the lead as typed and cache nothing.
5. Rows with `source='manual'` (pins and ignores) always win and are never overwritten by GeoNames answers.

Expected behaviour (each must be a test, with mocked GeoNames responses):

| Typed | GeoNames returns | Result | ERPNext gets |
|---|---|---|---|
| `chd` | Chandigarh with alternate name `CHD` (via `q`) | resolved | City Chandigarh, State Chandigarh, Country India |
| `Bombay` | Mumbai with alternate name `Bombay` | resolved | Mumbai, Maharashtra, India |
| `Ludhiana City 141001` | Ludhiana | resolved | Ludhiana, Punjab, India |
| `Punjab` | cities in Punjab (matched via state name, not a place name) | not_found + suggestion | `Punjab` unchanged |
| `Delhi Road, Meerut` | Delhi | not_found + suggestion (Delhi) | unchanged |
| `ldh` | nothing, or places without an `ldh` name | not_found (+ suggestion if any) | `ldh` unchanged |
| `ldh` (similar small town such as Lodha in results) | Lodha | not_found + suggestion | `ldh` unchanged (never Lodha) |
| `Aurangabad` | Aurangabad in Maharashtra **and** Bihar | ambiguous | City Aurangabad, Country India, no State |

## 4. Data changes (`cities.db`)

Extend `city_aliases`. The migration must work on an existing `cities.db`: on start, `ALTER TABLE ... ADD COLUMN` for each missing column, checked with `PRAGMA table_info`.

| Column | Type | Meaning |
|---|---|---|
| `typed_example` | TEXT | The last raw text a lead typed for this key (max 100 characters) |
| `last_seen_at` | TEXT | UTC time of the last lead with this key |
| `suggested_city`, `suggested_state`, `suggested_country` | TEXT | Best guess for `not_found`; for `ambiguous`, the largest candidate |
| `suggested_geoname_id`, `suggested_population` | INTEGER | Of that guess |
| `reported_at` | TEXT | UTC time it was first included in a daily email; NULL = not yet reported |

- **No lead data in this file** (decision 7): no lead names, lead IDs, phone numbers, emails or lead sources, in any column or table.
- Add result value **`ignored`** to `RESULTS`. An ignored row has `source='manual'`.
- New table `city_meta(key TEXT PRIMARY KEY, value TEXT)` for the daily report state (`last_report_day`, `report_claim`).
- **`hits` counts leads, not attempts.** The payload is rebuilt on every retry, so `process_lead()` passes `enrich_payload(payload, cfg, lid, count=...)` with `count` true only when the lead has `attempts == 0` and `requeues == 0` (its first attempt ever). `hits` and `last_seen_at` change only when `count` is true. Mappings still apply on every attempt.

## 5. Daily report email

**Schedule** (in `maintenance()`; no cron, no new process):

1. Do nothing unless `city_lookup.daily_report` is true.
2. Compute local time in `city_lookup.timezone` (default `Asia/Kolkata`) with `zoneinfo`. Add `tzdata` to `requirements.txt` so Windows test machines work.
3. If local time ≥ `daily_report_time` (default `17:00`) and `last_report_day` ≠ today's local date, claim the run **atomically**. `maintenance()` runs in every worker thread, so use something like `UPDATE city_meta SET value=? WHERE key='report_claim' AND value<>?` and check `rowcount`. Only one thread may send.
4. Items:
   - **new**: rows with `result IN ('not_found','ambiguous')`, `source='geonames'` and `reported_at IS NULL`;
   - **waiting**: rows with the same result and source, `reported_at IS NOT NULL`, seen in the last 30 days.
5. **No new items:** set `last_report_day = today` and send nothing. Log at info level.
6. **New items:** build the email, then send it in a short-lived background thread (decision 10), so the worker returns to leads at once.
   - **On success** (in that thread): set `reported_at = now` for the new items and `last_report_day = today`.
   - **On failure** (in that thread): log a warning (redacted) and release the claim so it retries, but at most once every 15 minutes, and not after local midnight. The next day then includes them as new.
   - While the thread is sending, the claim stays taken, so no other thread starts a second send.
7. If the service was down at 17:00, send at the first maintenance run after 17:00 the same day.

**Recipients and transport:** `alert_email.to` through the existing SMTP settings. Extend `send_email(cfg, subject, body, html=None)` to add an optional HTML alternative (`EmailMessage.add_alternative`), keeping existing calls working. The subject uses `alert_email.subject_prefix` (default `[FB Leads]`).

**Content:**

- **Subject:** `[FB Leads] 3 new unmatched cities - 30 Nov 2026`
- **Lines up to the first section:**
  - Intro line: "Leads with these cities were sent to ERPNext as typed. Choose an action; it applies to future leads only."
  - Section "New": the new items, sorted by `hits` descending, at most 100.
  - Each item shows:
    - what was typed (`typed_example`), the number of leads (`hits`), and the first and last seen dates (shown in IST);
    - no lead names, sources or other lead details (decision 7);
    - the suggestion as "City, State, Country (pop. N)", using GeoNames' population, or "no suggestion";
    - for ambiguous items, the note "exists in more than one state".
  - Each item has links: **Map to <suggestion>** (only when there is a suggestion) · **Map to another city** · **Ignore**.
- **Section "Still waiting":** the waiting items in compact form (typed, leads, links), at most 50, with "N more" if truncated.
- **Footer:** the links expire on <date>, plus how to do the same with the admin API (`POST /admin/cities`).
- Plain-text and HTML versions with the same content.
- **Escape all lead-typed text in the HTML** (`html.escape`). It is untrusted input.

## 6. One-click links

**Endpoints** (public, no admin key; the signed token is the authorisation):

- `GET /webhook/city-link?t=<token>`: show a small confirmation page and **change nothing**. Email security scanners open links automatically, so a GET must never apply an action.
  - Map to suggestion: "Map "ldh" to **Ludhiana, Punjab, India** for future leads?" with a **Confirm** button.
  - Map to another city: a form with City (required), State (optional) and Country (default `India`), plus **Save**.
  - Ignore: "Never map "xyz"; send it as typed and stop listing it?" with a **Confirm** button.
  - Show the current mapping if the spelling is already mapped or ignored.
- `POST /webhook/city-link`: form fields `t` (token) plus the form fields. Verify, apply, and show a result page: "Done: "ldh" → Ludhiana, Punjab, India. Leads already in ERPNext are unchanged."
  - **Map:** `set_manual(alias, city, state, country)`.
  - **Ignore:** set `result='ignored'`, `source='manual'`, and clear City, State and Country.
  - Applying the same action twice is harmless. The latest action wins.

**Token:** `base64url(json_payload) + "." + base64url(HMAC-SHA256(secret, base64url(json_payload)))`

- **Payload:** `{"v":1, "a":"map_suggested"|"map_other"|"ignore", "k":<alias key>, "u":<row updated_at, or "" if no row>, "c":<city>, "s":<state>, "n":<country>, "exp":<unix time>}`. `c`, `s` and `n` are only present for `map_suggested`.
- **Stale links** (decision 9): on GET and POST, compare `u` with the row's current `updated_at` (`""` if the row no longer exists). If they differ, show an HTTP 409 page: "This link is out of date: "ldh" was changed after the email was sent", with the current mapping, and change nothing. Every change (map, ignore, forget, and a GeoNames re-lookup after forget) sets a new `updated_at`, so all earlier links for that spelling go stale. Timestamps must have enough precision that two changes in the same second still differ (store `updated_at` with microseconds, or add a change counter).
- **Secret:** `city_lookup.link_secret` if set (at least 32 characters). Otherwise derive it as `HMAC-SHA256(admin_api_key, "city-link-v1")`; rotating the admin key then invalidates old links.
- **Expiry:** `link_expiry_days` (default 7) from the time the email was built.
- **Verification:** constant-time compare (`hmac.compare_digest`), check `exp`, check the action and key are valid.
- **Errors:**
  - Tampered or invalid token: HTTP 400 page.
  - Expired token: HTTP 410 page that explains how to use `POST /admin/cities` instead.
  - Unknown alias: apply anyway. A map creates the row; an ignore creates an ignored row.

**Page and security requirements:**

- **Pages:** minimal inline HTML, no external assets, readable on a phone.
- **Escaping:** HTML-escape every value shown.
- **Response headers:**
  - `Cache-Control: no-store`
  - `X-Robots-Tag: noindex`
  - `Referrer-Policy: no-referrer`
  - `Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; form-action 'self'`
- **Rate limit:** simple in-memory limit of 30 requests per minute per client IP (first `X-Forwarded-For` value), answering 429 above that.
- **Logging:** log each applied action (`city link: 'ldh' mapped to Ludhiana (Punjab, India)`). Never log the token or the secret.
- **Absolute URLs:** build them from `city_lookup.public_base_url` (e.g. `https://<your-domain>`).

## 7. Configuration (`credentials.json` → `city_lookup`)

```json
"city_lookup": {
  "geonames_username": "<your GeoNames username>",
  "country": "IN",
  "daily_report": true,
  "daily_report_time": "17:00",
  "timezone": "Asia/Kolkata",
  "public_base_url": "https://<your-domain>",
  "link_expiry_days": 7
}
```

| Key | Default | Validation |
|---|---|---|
| `daily_report` | `false` | bool. When true, `alert_email` and `public_base_url` are required (config error otherwise) |
| `daily_report_time` | `"17:00"` | `HH:MM`, 24-hour |
| `timezone` | `"Asia/Kolkata"` | must load with `zoneinfo` |
| `public_base_url` | none | must start with `https://`; trailing `/` stripped |
| `link_expiry_days` | `7` | integer 1 to 30 |
| `link_secret` | derived | string, at least 32 characters if set |
| `fuzzy` | removed | if present: log a warning "ignored, fuzzy matching was removed". Do **not** fail the config |

- Add `link_secret` to `_known_secrets()` so `redact()` hides it.
- Invalid values must raise the same style of `RuntimeError` as the existing validation, so a broken edit keeps the previous settings (existing behaviour).

## 8. Admin API additions (all with `X-Admin-Key`)

- `GET /admin/cities?result=ignored` works; `ignored` is in `RESULTS`. The responses include the new columns.
- `POST /admin/cities/ignore` with `{"alias": "..."}` ignores a spelling.
- `POST /admin/cities/report` with `{"dry_run": true}` returns the report as JSON (items, subject, text body) without sending or marking anything. With `{"dry_run": false}` it sends now and marks the items reported, without changing `last_report_day`.
- Existing `POST /admin/cities` (map) and `DELETE /admin/cities/<alias>` (forget; also un-ignores) keep working.

## 9. Do not

- Update or re-send leads with status `done`, or call ERPNext for anything other than the normal lead push.
- Block, delay or fail a lead because of city lookup, the report or the email.
- Add fuzzy matching back, or accept GeoNames' top result without the exact-name check.
- Add new services, processes, cron jobs or external dependencies other than `tzdata`.
- Change behaviour unrelated to cities. All existing suites must still pass (`smoke_test.py`, `website_test.py`, `email_test.py`).
- Put real credentials, usernames, domains or personal data in tests or docs examples beyond the placeholders already used.

## 10. Tests (extend `city_test.py`; mocked GeoNames and a local SMTP server as in `email_test.py`)

- Every row of the table in section 3.
- No fuzzy request is ever sent; the `name=` search is gone.
- Suggestion stored for `not_found`; nothing stored for a GeoNames failure.
- Usage fields: `hits` and `last_seen_at` change once per lead, not on its retries or requeues; `typed_example` is kept.
- `cities.db` contains no lead names, IDs, phones, emails or sources after a full run (inspect every table and column).
- Ignored spelling: sent as typed, not in reports, not overwritten by GeoNames.
- Migration: an old `cities.db` without the new columns is upgraded and keeps its rows.
- Report scheduling, with an injectable clock (do not sleep in tests):
  - not before 17:00 IST; sent at or after;
  - exactly once per day, even with two worker threads calling `maintenance()`;
  - nothing sent on a day with no new items;
  - an SMTP failure retries after 15 minutes and does not mark items reported;
  - the send runs in a background thread: `maintenance()` returns before the SMTP server answers;
  - items are marked `reported_at` after success; "Still waiting" holds previously reported items.
- Email content: subject count and date; sections; links present per item (no "Map to suggestion" without a suggestion); `<script>` typed by a lead is escaped in the HTML.
- Links:
  - GET changes nothing;
  - POST applies map_suggested, map_other (with form values) and ignore;
  - tampered token → 400; expired → 410; token for another alias or action is rejected;
  - stale token (the spelling was changed after the email) → 409 on GET and POST, nothing changed;
  - rate limit returns 429;
  - required headers are present;
  - the next lead uses the new mapping and no GeoNames call is made.
- Admin: `ignore`, `report` with dry run and without, `result=ignored` filter.
- Config validation for every new key, including the `fuzzy` warning (config still loads).

## 11. Docs and deploy

- **README:** update the city section. Cover strict matching, removal of fuzzy matching, the daily email, one-click links, the new config keys and the admin endpoints. Note that mappings apply to future leads only.
- **`requirements.txt`:** add `tzdata`.
- **Deploy notes:** no nginx change (links are under `/webhook/`). On the server:
  1. `git pull`
  2. `pip install -r requirements.txt`
  3. Add the new `city_lookup` keys.
  4. `sudo systemctl restart fb-leads`
  5. Test with `POST /admin/cities/report {"dry_run": true}`.

## 12. Acceptance checklist

- [ ] `chd` resolves to Chandigarh through an alternate name; `ldh` stays `ldh` and appears in the next report with any suggestion.
- [ ] No input is ever changed to a place whose name or alternate names do not exactly equal what was typed.
- [ ] One email at 17:00 IST on days with new unmatched cities, to `alert_email.to`; none on other days; never twice in one day.
- [ ] Each link opens a confirmation page and applies only on Confirm; it works from a phone outside the office and expires after 7 days.
- [ ] Ignored spellings are never listed again and are sent as typed.
- [ ] Leads already `done` are never changed or re-sent.
- [ ] All test suites pass.
