"""One verified copy per authorized Lima cycle; no database access."""
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

LIMA = ZoneInfo("America/Lima")
UTC = dt.timezone.utc
HOURS = (7, 11, 15, 19, 23)
EVENTS = {"schedule", "workflow_dispatch"}
REPO = "u19622/d1-sync"
BASE = "https://api.github.com/repos/" + REPO
RESULT = re.compile(r"^(?:\S+\s+)?DR_SYNC_RESULT=(\{.*\})\s*$")
LIMIT = 2_000_000

class Unknown(Exception):
    pass

def parse_utc(value):
    if not isinstance(value, str):
        raise ValueError("invalid timestamp")
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("naive timestamp")
    return t.astimezone(UTC)

def cycle(now):
    local = now.astimezone(LIMA)
    hours = [h for h in HOURS if h <= local.hour]
    if not hours:
        return None
    start = local.replace(hour=hours[-1], minute=0, second=0, microsecond=0)
    next_hour = next((h for h in HOURS if h > start.hour), None)
    end = (start.replace(hour=next_hour) if next_hour is not None
           else (start + dt.timedelta(days=1)).replace(hour=0))
    return start.astimezone(UTC), end.astimezone(UTC)

def matching_cut(log, start, end):
    for line in log.splitlines():
        m = RESULT.match(line)
        if not m:
            continue
        try:
            d = json.loads(m.group(1))
            if d.get("status") != "applied" or d.get("checks") != "counts_and_payload":
                continue
            cut = parse_utc(d.get("source_cut_utc"))
        except (ValueError, TypeError, AttributeError) as e:
            raise Unknown("Malformed verification marker") from e
        if start <= cut < end:
            return cut
    return None

class SafeRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        dest = urllib.parse.urlsplit(newurl)
        if dest.scheme != "https" or dest.username or dest.password:
            raise Unknown("Unsafe redirect")
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and dest.netloc != "api.github.com":
            new.remove_header("Authorization")
        return new

def make_get(token):
    if not token:
        raise Unknown("Missing Actions read token")
    opener = urllib.request.build_opener(SafeRedirect())
    def get(path):
        if not path.startswith("/actions/"):
            raise Unknown("Unexpected API path")
        for attempt in range(3):
            req = urllib.request.Request(BASE + path, headers={
                "Authorization": "Bearer " + token,
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "d1-cycle-guard",
            })
            try:
                with opener.open(req, timeout=10) as r:
                    raw = r.read(LIMIT + 1)
                if len(raw) > LIMIT:
                    raise Unknown("Verification response too large")
                return raw.decode("utf-8", errors="strict")
            except (urllib.error.URLError, TimeoutError, UnicodeError):
                if attempt == 2:
                    raise Unknown("GitHub evidence unavailable") from None
                time.sleep(2 ** attempt)
        raise Unknown("GitHub evidence unavailable")
    return get

def collection(get, path, key):
    try:
        result = json.loads(get(path))
        rows = result[key]
        if not isinstance(rows, list) or result["total_count"] > len(rows):
            raise Unknown("Incomplete evidence page")
        return rows
    except (ValueError, TypeError, KeyError, AttributeError):
        raise Unknown("Invalid GitHub evidence response") from None

def job_cut(get, path, start, end):
    jobs = collection(get, path, "jobs")
    for job in jobs:
        jid = job.get("id")
        if job.get("name") != "sync" or job.get("status") != "completed":
            continue
        if job.get("conclusion") == "skipped":
            continue
        copy_steps = [s for s in job.get("steps", []) if s.get("name") ==
                      "Sync approved schedule; inspect only after pushes"]
        if copy_steps and all(s.get("conclusion") == "skipped" for s in copy_steps):
            continue
        if not isinstance(jid, int):
            raise Unknown("Invalid job ID")
        cut = matching_cut(get(f"/actions/jobs/{jid}/logs"), start, end)
        if cut is not None:
            return cut
    return None


def prior_cut(get, current_id, start, end, attempt=1):
    if not 1 <= attempt <= 50:
        raise Unknown("Invalid run attempt")
    for previous in range(attempt - 1, 0, -1):
        cut = job_cut(get, f"/actions/runs/{current_id}/attempts/{previous}/jobs?per_page=100", start, end)
        if cut is not None:
            return current_id, cut
    # Include a little history to cover delayed execution across a boundary.
    since = (start - dt.timedelta(hours=4)).isoformat().replace("+00:00", "Z")
    query = urllib.parse.urlencode({"branch": "main", "status": "completed",
                                   "created": ">=" + since, "per_page": 100})
    runs = collection(get, "/actions/workflows/sync-safe.yml/runs?" + query,
                      "workflow_runs")
    for run in runs:
        if (run.get("id") == current_id or run.get("event") not in EVENTS
                or run.get("head_branch") != "main" or run.get("status") != "completed"):
            continue
        # Completed before the window cannot contain a cut inside it.
        if run.get("updated_at"):
            try:
                if parse_utc(run["updated_at"]) < start:
                    continue
            except (ValueError, TypeError):
                raise Unknown("Invalid run timestamp") from None
        rid = run.get("id")
        if not isinstance(rid, int):
            raise Unknown("Invalid run ID")
        # An applied result is evidence even if a later job step failed.
        cut = job_cut(get, f"/actions/runs/{rid}/jobs?per_page=100", start, end)
        if cut is not None:
            return rid, cut
    return None

def decide(event, now, current_id, get, attempt=1):
    if event == "push":
        return "inspect", None
    if event not in EVENTS:
        raise Unknown("Unsupported trigger")
    window = cycle(now)
    if window is None:
        return "skip_night", None
    prior = prior_cut(get, current_id, *window, attempt=attempt)
    return ("skip_verified", prior) if prior else ("apply", None)

def main():
    try:
        event = os.environ["GITHUB_EVENT_NAME"]
        if os.environ["GITHUB_REPOSITORY"] != REPO or os.environ["GITHUB_REF"] != "refs/heads/main":
            raise Unknown("Unexpected repository or branch")
        get = make_get(os.environ.get("GH_TOKEN")) if event in EVENTS else None
        mode, prior = decide(event, dt.datetime.now(UTC), int(os.environ["GITHUB_RUN_ID"]), get, int(os.environ.get("GITHUB_RUN_ATTEMPT", "1")))
        if prior:
            print(f"DR_SYNC_SKIP=verified_prior run={prior[0]} source_cut_utc={prior[1].isoformat()}")
        elif mode == "skip_night":
            print("DR_SYNC_SKIP=overnight_pause")
        else:
            print("DR_SYNC_GUARD=" + mode)
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
            f.write("mode=" + mode + "\n")
    except (Unknown, KeyError, ValueError, OSError) as e:
        # Never print URLs, tokens or downloaded logs. Failure is visible, not an assumed success.
        print("DR_SYNC_GUARD_ERROR: evidence unavailable or invalid; no copy attempted", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
