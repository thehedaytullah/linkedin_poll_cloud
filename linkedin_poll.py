#!/usr/bin/env python3
"""Poll LinkedIn's unauthenticated guest job search hourly and write new Netherlands postings to Supabase.

    GET https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search
        ?keywords=<title>&location=<location>&f_TPR=r4500&sortBy=DD&start=0

No login, no cookie, no browser: plain requests + BeautifulSoup. f_TPR=r4500 is a 75-minute window against a
60-minute schedule, so the 15-minute overlap covers a run that was skipped or failed. Re-reading the overlap
costs nothing: rows upsert on the LinkedIn job id.

One page per search (start=0) and at most 20 cards from it, so the traffic looks like someone browsing rather
than a crawler. Searches run in random order with a random pause between them, and a 429/403/999 backs off for
a random few seconds and retries.

    linkedin_poll.py                 # all titles for both profiles, write to Supabase
    linkedin_poll.py --dry-run       # fetch and report, write nothing
    linkedin_poll.py -p shaurya      # one profile's titles
    linkedin_poll.py --create-table  # create public.linkedin_jobs, then exit
"""
from __future__ import annotations

import argparse
import os
import random
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

import requests
import yaml
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parent
LOG = ROOT / "data" / "linkedin_poll.log"

API = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search"
POSTING = "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{job_id}"   # the card has no body text
LOCATION = "Netherlands"

MIN_WINDOW = 4500         # 75 minutes: the floor, so a run minutes after the last one still sees something
MAX_WINDOW = 7 * 86400    # a week: the ceiling, so a long gap cannot ask LinkedIn for everything ever posted
PAGE = 10                 # LinkedIn's own page size for this endpoint, measured: start=0/10/20 each give 10
PER_SEARCH = 30           # most cards to take for one search role, across pages
RETRIES = 3


def _pause(name: str, lo: float, hi: float) -> tuple[float, float]:
    """A pause range, overridable from the environment as "lo,hi" seconds.

    The same file runs here and on GitHub Actions, and the two need different pacing: a GitHub runner's
    datacenter address draws a 429 on roughly half of all searches, where this Mac's home connection draws
    almost none. Rather than slow the Mac down to suit the runner, the workflow sets wider values itself.
    """
    raw = os.environ.get(name, "").strip()
    if raw:
        try:
            a, b = (float(x) for x in raw.split(",", 1))
            if 0 <= a <= b <= 600:
                return a, b
            print(f"  ignoring {name}={raw!r}: want 0 <= lo <= hi <= 600", file=sys.stderr)
        except ValueError:
            print(f"  ignoring {name}={raw!r}: want two numbers, 'lo,hi'", file=sys.stderr)
    return lo, hi


PAUSE = _pause("POLL_PAUSE", 4.0, 12.0)              # seconds between searches
PAGE_PAUSE = _pause("POLL_PAGE_PAUSE", 8.0, 14.0)    # between pages of one search: pages are the extra load
DESC_PAUSE = _pause("POLL_DESC_PAUSE", 2.0, 10.0)    # between description fetches
BLOCKED_WAIT = _pause("POLL_BLOCKED_WAIT", 3.0, 15.0)  # first backoff after a 429/403/999; doubles each retry

# A plain desktop browser string. Deliberately carries nothing identifying about the user.
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# LinkedIn sometimes returns neighbouring countries for a Netherlands search, so the card's own location
# decides. Dutch cities are listed because "Amsterdam, North Holland" often arrives without the country.
NL = re.compile(
    r"\b(netherlands|nederland|holland|amsterdam|rotterdam|den haag|the hague|utrecht|eindhoven|groningen|"
    r"tilburg|almere|breda|nijmegen|apeldoorn|haarlem|arnhem|enschede|amersfoort|zaanstad|hertogenbosch|"
    r"haarlemmermeer|zwolle|leiden|leeuwarden|maastricht|dordrecht|ede|alphen|alkmaar|delft|venlo|deventer|"
    r"helmond|hilversum|amstelveen|oss|roosendaal|hoofddorp|houten|veldhoven|zoetermeer|schiphol)\b", re.I)

SCHEMA = """
create table if not exists public.linkedin_jobs (
    id            text primary key,          -- 'linkedin:<job_id>'
    job_id        text not null unique,      -- LinkedIn's own posting id
    title         text,
    company       text,
    location      text,
    job_url       text,
    posted_text   text,                      -- the card's wording, e.g. '2 hours ago'
    posted_at     timestamptz,               -- the card's <time datetime=...>, when it has one
    description   text,                      -- body text, from the posting page (the search cards carry none)
    salary        text,                      -- as the posting states it; most postings state nothing
    seniority     text,                      -- the posting's own criteria list, from that same request
    employment_type text,
    job_function  text,
    industries    text,
    profiles      text,                      -- whose search found it, comma separated
    search_title  text,                      -- the keyword that found it first
    is_active     boolean not null default true,
    first_seen_at timestamptz not null default now(),
    fetched_at    timestamptz not null default now()   -- last time this row was written: readers' watermark
);
create index if not exists linkedin_jobs_fetched_at on public.linkedin_jobs (fetched_at);
alter table public.linkedin_jobs
    add column if not exists salary text, add column if not exists seniority text,
    add column if not exists employment_type text, add column if not exists job_function text,
    add column if not exists industries text;
alter table public.linkedin_jobs enable row level security;
"""

UPSERT = """
insert into public.linkedin_jobs
       (id, job_id, title, company, location, job_url, posted_text, posted_at, description, salary,
        seniority, employment_type, job_function, industries, profiles, search_title, is_active, fetched_at)
values (%(id)s, %(job_id)s, %(title)s, %(company)s, %(location)s, %(job_url)s, %(posted_text)s,
        %(posted_at)s, %(description)s, %(salary)s, %(seniority)s, %(employment_type)s, %(job_function)s,
        %(industries)s, %(profiles)s, %(search_title)s, true, now())
    on conflict (id) do update set
       title = excluded.title, company = excluded.company, location = excluded.location,
       job_url = excluded.job_url, posted_text = excluded.posted_text, posted_at = excluded.posted_at,
       -- never overwrite text we already have with a null from a blocked re-fetch
       description = coalesce(excluded.description, public.linkedin_jobs.description),
       salary = coalesce(excluded.salary, public.linkedin_jobs.salary),
       seniority = coalesce(excluded.seniority, public.linkedin_jobs.seniority),
       employment_type = coalesce(excluded.employment_type, public.linkedin_jobs.employment_type),
       job_function = coalesce(excluded.job_function, public.linkedin_jobs.job_function),
       industries = coalesce(excluded.industries, public.linkedin_jobs.industries),
       is_active = true, fetched_at = now(),
       -- keep whoever found it first and add the new profile if it is not already listed
       profiles = (select string_agg(distinct p, ',' order by p)
                     from unnest(string_to_array(public.linkedin_jobs.profiles || ',' || excluded.profiles,
                                                 ',')) as p)
 returning (xmax = 0) as inserted
"""


def log(msg: str) -> None:
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S}  {msg}"
    print(line, flush=True)
    try:
        LOG.parent.mkdir(parents=True, exist_ok=True)
        with LOG.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception as e:                      # logging must never take the run down with it
        print(f"  ! could not write {LOG.name}: {e}", flush=True)


def load_env() -> None:
    """ENV_FILE, else this repo's .env, else job_agent's .env (where the secrets are kept on the Mac)."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    for p in (os.environ.get("ENV_FILE"), ROOT / ".env", ROOT.parent / "job_agent" / ".env"):
        if p and Path(p).exists():
            load_dotenv(p)
            return


def window_from_table(dsn: str) -> tuple[int, str] | None:
    """How long since this table was last written, for a runner with no local files (GitHub Actions). The
    profiles' last-email markers live in data/, which is not committed, so in the cloud the table itself is the
    only record of when a poll last succeeded - and for an hourly runner that never sleeps, that is the better
    marker anyway."""
    try:
        import psycopg
        with psycopg.connect(dsn, connect_timeout=30) as con:
            last = con.execute("select max(fetched_at) from public.linkedin_jobs").fetchone()[0]
    except Exception as e:
        log(f"  ! could not read the last poll time ({type(e).__name__}); using the 75 minute floor")
        return None
    if not last:
        return None
    secs = int((datetime.now(last.tzinfo) - last).total_seconds())
    if secs <= MIN_WINDOW:
        return MIN_WINDOW, f"last poll {secs // 60} min ago, floored at 75 min"
    if secs >= MAX_WINDOW:
        return MAX_WINDOW, f"last poll {secs // 86400} days ago, capped at 7 days"
    return secs, f"since the last poll, {secs // 3600}h {secs % 3600 // 60}m ago"


def window_for(profiles: set[str], dsn: str | None = None) -> tuple[int, str]:
    """Seconds to search back over, and why. LinkedIn only takes a relative window (f_TPR=r<seconds>), so the
    watermark becomes a lookback: the time since the oldest last-email among the profiles this search serves.

    The marker is the profile's own data/last_email.txt, written when a digest goes out. If a run scores
    nothing worth sending, no email goes out, the marker stays put, and the next poll reaches back over the
    same ground - which is the point: a night of missed runs is covered instead of lost. Re-reading costs
    nothing because rows upsert on the LinkedIn job id."""
    oldest, who = None, ""
    for p in sorted(profiles):
        f = ROOT / "profiles" / p / "data" / "last_email.txt"
        try:
            t = datetime.fromisoformat(f.read_text(encoding="utf-8").strip())
        except (FileNotFoundError, ValueError):
            continue
        if oldest is None or t < oldest:
            oldest, who = t, p
    if oldest is None:
        # No local marker: a cloud runner, or a first run. Fall back to the table, then to the floor.
        if dsn:
            from_table = window_from_table(dsn)
            if from_table:
                return from_table
        return MIN_WINDOW, "no last-email marker yet"
    secs = int((datetime.now() - oldest).total_seconds())
    if secs <= MIN_WINDOW:
        return MIN_WINDOW, f"last email to {who} {secs // 60} min ago, floored at 75 min"
    if secs >= MAX_WINDOW:
        return MAX_WINDOW, f"last email to {who} {secs // 86400} days ago, capped at 7 days"
    return secs, f"since the last email to {who}, {secs // 3600}h {secs % 3600 // 60}m ago"


SUFFIXES = ("s", "es", "ing", "ings", "ed", "er", "ers")


def _toks(s: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", (s or "").lower())


def _flat(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


def _same_word(a: str, b: str) -> bool:
    """Equal, or the same word with an ordinary English ending: engineer/engineering, solution/solutions.
    Only these endings count, so 'product' does not match 'production'."""
    if a == b:
        return True
    short, long = (a, b) if len(a) <= len(b) else (b, a)
    return len(short) >= 4 and any(long == short + suf for suf in SUFFIXES)


def wanted_by(profiles: dict, title: str) -> str | None:
    """The first profile whose search roles this title resembles, or None to skip it.

    Only a pre-filter: it decides whether the posting page is worth one request, and the agent's own route()
    still makes the real decision later. So it is deliberately looser than route() - it compares word by word,
    which catches the wording route() misses ('Data Engineering Manager' against 'Data Engineer',
    'Solutions Architect' against 'Solution Architect').

    Checked against every title in both profiles' databases (26,636 of them): it drops nothing route() keeps,
    while skipping the body text of 94-97%. Excludes keep route()'s exact-phrase rule on purpose - widening
    them would drop jobs route() keeps, because 'engineer' would then swallow 'Engineering Insights'.
    """
    toks, padded = _toks(title), f" {_flat(title)} "
    for name, cfg in profiles.items():
        if any(f" {_flat(w)} " in padded for w in cfg["exclude"]):
            continue
        for phrase in cfg["titles"]:
            want = _toks(phrase)
            if want and all(any(_same_word(t, w) for t in toks) for w in want):
                return name
    return None


def criterion(soup, heading: str) -> str | None:
    """The value under one of the posting's criteria headings (Seniority level, Employment type, …)."""
    h3 = soup.find("h3", class_="description__job-criteria-subheader",
                   string=lambda t: t is not None and heading in t)
    span = h3.find_next_sibling("span", class_="description__job-criteria-text") if h3 else None
    return span.get_text(strip=True) if span else None


def details_for(session: requests.Session, job_id: str) -> dict:
    """Everything the posting page gives: body text, salary and the criteria list, from the one request we
    are already making for the description. Same unauthenticated path as the search: no login."""
    wait = random.uniform(*BLOCKED_WAIT)
    for attempt in range(1, RETRIES + 1):
        try:
            r = session.get(POSTING.format(job_id=job_id), timeout=30)
        except requests.RequestException:
            return None
        if r.status_code == 200:
            soup = BeautifulSoup(r.text, "html.parser")
            body = (soup.select_one("div.show-more-less-html__markup")
                    or soup.select_one("div.description__text")
                    or soup.select_one("section.description"))
            text = None
            if body:
                text = re.sub(r"\n{3,}", "\n\n", body.get_text("\n", strip=True)) or None
            pay = soup.select_one("div.compensation__salary")
            return {
                "description": text,
                "salary": pay.get_text(" ", strip=True) if pay else None,
                "seniority": criterion(soup, "Seniority level"),
                "employment_type": criterion(soup, "Employment type"),
                "job_function": criterion(soup, "Job function"),
                "industries": criterion(soup, "Industries"),
            }
        if r.status_code in (429, 403, 999) and attempt < RETRIES:
            time.sleep(wait)
            wait *= 2
            continue
        return {}
    return {}


def titles_for(profile: str) -> list[str]:
    cfg = yaml.safe_load((ROOT / "profiles" / profile / "config.yaml").read_text(encoding="utf-8"))
    s = cfg.get("search", {}) or {}
    return [t for t in (s.get("titles") or []) if t]


def filters_for(profiles: list[str]) -> dict:
    """Each profile's search roles and excluded words, for the pre-filter. titles_frequent counts too: those
    are roles the profile wants, they just drive a different search."""
    out = {}
    for p in profiles:
        cfg = yaml.safe_load((ROOT / "profiles" / p / "config.yaml").read_text(encoding="utf-8"))
        sc = cfg.get("search", {}) or {}
        out[p] = {
            "titles": sorted({t for t in (sc.get("titles") or []) + (sc.get("titles_frequent") or []) if t},
                             key=len, reverse=True),
            "exclude": [w for w in ((cfg.get("filters", {}) or {}).get("title_exclude") or []) if w],
        }
    return out


def fetch(session: requests.Session, keywords: str, window: int, start: int = 0,
          retries: int = RETRIES) -> list[dict]:
    """One search, one page. Returns the cards it could parse, or [] if LinkedIn would not serve us."""
    q = {"keywords": keywords, "location": LOCATION, "f_TPR": f"r{window}", "sortBy": "DD", "start": start}
    url = f"{API}?{urlencode(q)}"
    wait = random.uniform(*BLOCKED_WAIT)
    for attempt in range(1, retries + 1):
        try:
            r = session.get(url, timeout=30)
        except requests.RequestException as e:
            log(f"    ! {keywords}: {type(e).__name__}: {e}")
            return []
        if r.status_code == 200:
            return parse(r.text, keywords)
        if r.status_code in (429, 403, 999):     # 999 is LinkedIn's own "no thanks"
            if attempt == retries:
                if retries > 1:
                    log(f"    ! {keywords}: HTTP {r.status_code} after {retries} tries – giving up on this search")
                return []
            log(f"    HTTP {r.status_code} on '{keywords}' – waiting {wait:.1f}s (try {attempt}/{retries})")
            time.sleep(wait)
            wait *= 2                            # a blocked caller that keeps the same pace stays blocked
            continue
        if r.status_code == 404:                 # nothing posted in the window: LinkedIn 404s an empty page
            return []
        log(f"    ! {keywords}: unexpected HTTP {r.status_code}")
        return []
    return []


def search(session: requests.Session, keywords: str, window: int) -> list[dict]:
    """A search role's cards, paging only when it is worth it.

    sortBy=DD puts the newest first, so on a normal hourly run the first page of 10 already holds everything
    posted in the window - a second page would be older than the window and wasted. After a gap the window
    stretches to hours or days, where 10 is a cap rather than the whole answer and the surplus would be lost,
    which is what the watermark exists to prevent. So: page on only while the window is long and each page
    comes back full, up to PER_SEARCH.
    """
    cards = fetch(session, keywords, window)
    if window <= MIN_WINDOW:
        return cards[:PER_SEARCH]
    while len(cards) < PER_SEARCH and len(cards) % PAGE == 0 and cards:
        time.sleep(random.uniform(*PAGE_PAUSE))
        # One attempt only for a later page. Page 1 is worth retrying - losing it loses the whole role - but
        # retrying page 3 spends three requests for at most ten older cards, and that is where the 429s came
        # from: 12 in one run when every page retried. A refused page just ends the paging.
        more = fetch(session, keywords, window, start=len(cards), retries=1)
        if not more:
            log(f"    {keywords}: stopping at {len(cards)} (no more pages served)")
            break
        seen = {c["id"] for c in cards}
        fresh = [c for c in more if c["id"] not in seen]
        cards += fresh
        if not fresh:                            # a page of nothing but repeats: asking again would loop
            log(f"    {keywords}: stopping at {len(cards)} (page {len(seen) // PAGE + 1} repeated earlier cards)")
            break
        if len(more) < PAGE:                     # a short page is the end of the results
            break
    return cards[:PER_SEARCH]


def parse(html: str, keywords: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    out = []
    for card in soup.select("li")[:PAGE]:
        urn = card.select_one("[data-entity-urn]")
        link = card.select_one("a.base-card__full-link") or card.select_one("a[href*='/jobs/view/']")
        title = card.select_one("h3.base-search-card__title")
        company = card.select_one("h4.base-search-card__subtitle a") or card.select_one("h4.base-search-card__subtitle")
        where = card.select_one("span.job-search-card__location")
        when = card.select_one("time")

        href = (link.get("href") or "").split("?")[0] if link else ""
        job_id = ""
        if urn:
            job_id = (urn.get("data-entity-urn") or "").rsplit(":", 1)[-1]
        if not job_id and href:
            m = re.search(r"-(\d{6,})$", href)
            job_id = m.group(1) if m else ""
        if not job_id or not title:
            continue

        posted_at = None
        if when and when.get("datetime"):
            try:
                posted_at = datetime.fromisoformat(when["datetime"]).replace(tzinfo=timezone.utc)
            except ValueError:
                pass

        out.append({
            "id": f"linkedin:{job_id}",
            "job_id": job_id,
            "title": title.get_text(strip=True),
            "company": company.get_text(strip=True) if company else None,
            "location": where.get_text(strip=True) if where else None,
            "job_url": href or None,
            "posted_text": when.get_text(strip=True) if when else None,
            "posted_at": posted_at,
            "search_title": keywords,
            "description": None, "salary": None, "seniority": None,
            "employment_type": None, "job_function": None, "industries": None,
        })
    return out


def backfill(dsn: str) -> int:
    """Fill in details for rows stored before the posting page was being read. Same one request per posting as
    a normal poll, so the pacing is the same; a posting that has since expired simply stays empty."""
    import psycopg
    with psycopg.connect(dsn, connect_timeout=30, row_factory=__import__("psycopg").rows.dict_row) as con:
        rows = con.execute(
            "select id, job_id from public.linkedin_jobs "
            "where is_active and (description is null or seniority is null) order by fetched_at desc").fetchall()
    log(f"==== backfill: {len(rows)} row(s) missing details ====")
    if not rows:
        return 0
    session = requests.Session()
    session.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})
    got = pay = gone = 0
    with psycopg.connect(dsn, connect_timeout=30, autocommit=True) as con:
        for i, r in enumerate(rows):
            d = details_for(session, r["job_id"])
            if not any(d.get(k) for k in ("description", "salary", "seniority")):
                gone += 1
            else:
                con.execute(
                    "update public.linkedin_jobs set "
                    "description = coalesce(%(description)s, description), "
                    "salary = coalesce(%(salary)s, salary), seniority = coalesce(%(seniority)s, seniority), "
                    "employment_type = coalesce(%(employment_type)s, employment_type), "
                    "job_function = coalesce(%(job_function)s, job_function), "
                    "industries = coalesce(%(industries)s, industries) where id = %(id)s",
                    {**{k: d.get(k) for k in ("description", "salary", "seniority", "employment_type",
                                              "job_function", "industries")}, "id": r["id"]})
                if d.get("description"):
                    got += 1
                if d.get("salary"):
                    pay += 1
            if (i + 1) % 25 == 0:
                log(f"  {i + 1}/{len(rows)} …")
            if i < len(rows) - 1:
                time.sleep(random.uniform(*DESC_PAUSE))
    log(f"Done: {got} description(s), {pay} salary(ies); {gone} posting(s) no longer served")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-p", "--profile", action="append",
                    help="only this profile's titles (repeatable); default: hedaytullah and shaurya")
    ap.add_argument("--dry-run", action="store_true", help="fetch and report, write nothing")
    ap.add_argument("--no-descriptions", action="store_true",
                    help="skip the per-posting body text (one fewer request each, but nothing can be scored)")
    ap.add_argument("--create-table", action="store_true", help="create public.linkedin_jobs and exit")
    ap.add_argument("--backfill-details", action="store_true",
                    help="fetch body text, salary and criteria for rows written before those were captured")
    a = ap.parse_args()

    load_env()
    dsn = os.environ.get("SUPABASE_DB_URL")
    if not dsn and not a.dry_run:
        log("! SUPABASE_DB_URL is not set (locally: environment or .env)")
        return 2

    import psycopg

    if a.create_table:
        with psycopg.connect(dsn, connect_timeout=30, autocommit=True) as con:
            con.execute(SCHEMA)
        log("public.linkedin_jobs is ready")
        return 0

    if a.backfill_details:
        return backfill(dsn)

    profiles = a.profile or ["hedaytullah", "shaurya"]
    # one search per (profile, title); a title both profiles share is searched once and credited to both
    searches: dict[str, set[str]] = {}
    for p in profiles:
        for t in titles_for(p):
            searches.setdefault(t, set()).add(p)
    order = list(searches)
    random.shuffle(order)                        # not alphabetical every hour

    window, why = window_for({p for ps in searches.values() for p in ps}, dsn)
    log(f"==== LinkedIn poll, {len(order)} search(es) over {LOCATION}, looking back "
        f"{window // 3600}h {window % 3600 // 60}m ({why}){' – DRY RUN' if a.dry_run else ''} ====")

    session = requests.Session()
    session.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})

    wanted = filters_for(profiles)
    seen: dict[str, dict] = {}
    skipped_non_nl = skipped_title = 0
    for i, keywords in enumerate(order):
        cards = search(session, keywords, window)
        kept = 0
        for c in cards:
            if not NL.search(c["location"] or ""):
                skipped_non_nl += 1
                continue
            # Skip the body text, and the row, for titles no profile would want. LinkedIn answers a keyword
            # loosely: 'Product Manager' comes back with Scientific Programmer and Junior AI engineer.
            if not wanted_by(wanted, c["title"]):
                skipped_title += 1
                continue
            kept += 1
            if c["id"] in seen:                  # the same posting found by two searches
                seen[c["id"]]["profiles"] |= searches[keywords]
            else:
                c["profiles"] = set(searches[keywords])
                seen[c["id"]] = c
        log(f"  {keywords}: {len(cards)} card(s), {kept} in NL")
        if i < len(order) - 1:
            time.sleep(random.uniform(*PAUSE))

    log(f"  {len(seen)} distinct NL posting(s) worth reading; {skipped_non_nl} outside NL and "
        f"{skipped_title} off-title dropped before any body text was fetched")

    if not a.no_descriptions and seen:
        # The search endpoint returns cards only. Without body text every row would park as 'waiting'
        # against min_text_chars, so the scorer would never see it. One extra guest request per posting.
        got = 0
        todo = list(seen.values())
        pay = 0
        for i, c in enumerate(todo):
            c.update({k: v for k, v in details_for(session, c["job_id"]).items() if v is not None})
            if c.get("description"):
                got += 1
            if c.get("salary"):
                pay += 1
            if i < len(todo) - 1:
                time.sleep(random.uniform(*DESC_PAUSE))
        log(f"  descriptions: {got}/{len(todo)} fetched, {pay} with a stated salary")

    if a.dry_run:
        for c in sorted(seen.values(), key=lambda x: x["title"]):
            log(f"    {c['title'][:46]:46} {str(c['company'])[:22]:22} "
                f"{len(c.get('description') or ''):>5} chars  {','.join(sorted(c['profiles']))}")
        log("  dry run: nothing written")
        return 0

    if not seen:
        log("  nothing to write")
        return 0

    new = 0
    with psycopg.connect(dsn, connect_timeout=30, autocommit=True) as con:
        con.execute(SCHEMA)                      # cheap, and keeps a fresh database working
        for c in seen.values():
            row = dict(c, profiles=",".join(sorted(c["profiles"])))
            if con.execute(UPSERT, row).fetchone()[0]:
                new += 1
    log(f"Done: {len(seen)} posting(s) written, {new} new")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        log("! interrupted")
        sys.exit(130)
