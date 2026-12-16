# linkedin_poll_cloud

Hourly LinkedIn job poll, running in GitHub Actions so it keeps going when the laptop is closed.

It reads LinkedIn's unauthenticated guest job search for two profiles' job titles over the Netherlands and
writes new postings to `public.linkedin_jobs` in Supabase. No login, no cookie, no browser: `requests` plus
BeautifulSoup.

**Scoring, tailoring and email are not here.** They run on the Mac (`job_agent_supabase/run_hourly.py`), which
reads this table when it next runs. That is the whole point of the split: the part that must never miss an hour
runs in the cloud, and the part that needs a Claude login and a resume runs at home.

## What it needs

One repository secret:

| secret | value |
|---|---|
| `SUPABASE_DB_URL` | the **IPv4 pooler** connection string, not the direct host |

GitHub runners have no IPv6, so a direct Supabase host cannot be reached at all. Use the pooler URL from
Supabase → Project Settings → Database → Connection string → **Session pooler**.

## Schedule

Twice an hour at `:23` and `:53`, each run sleeping a random 0–9 minutes first. GitHub starts every scheduled
workflow in the world on the same minute, so an exact cron both arrives in a crowd and looks like a robot.

## A caution worth reading

GitHub runners use datacenter IP ranges, which LinkedIn throttles far harder than a home connection. Expect
HTTP 429 sometimes; the poller backs off and retries, and a refused search is simply skipped until the next
hour. HTTP 999 is a different signal — IP reputation — and backing off will not clear it. If runs return 999
rather than 429, this approach will not work from GitHub and the poll needs to go back to the Mac or through a
proxy.

## Keeping it in step

`linkedin_poll.py` is maintained in `job_agent_supabase`. After changing it there:

    bash /Users/hedaytullahnawab/projects/job_agent_supabase/schedule/sync_cloud_repo.sh

That copies the poller, the workflow, the requirements and the two trimmed configs across, so the two copies
cannot drift apart unnoticed.

## The trimmed configs

`profiles/*/config.yaml` here hold only `search.titles`, `search.titles_frequent` and `filters.title_exclude` —
all the poller reads. Email addresses, resume paths and apply settings stay on the Mac and are deliberately
absent, so this repository holds no personal data.
