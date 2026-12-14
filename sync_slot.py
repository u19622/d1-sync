"""Deduplicate the Railway dispatch and the GitHub fallback by validated UTC slot."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import urlencode
from urllib.request import Request, urlopen

SLOT_HOURS = (0, 4, 12, 16, 20)
APPLY_EVENTS = ("schedule", "workflow_dispatch")
RECEIPT_PREFIX = "d1-neon-official-slot-v1-"
RESULT_PREFIX = "DR_SYNC_RESULT="


def utc(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Missing timezone")
    return dt.astimezone(timezone.utc)


def slot_for(created_at, event):
    timestamp = utc(created_at)
    if event not in APPLY_EVENTS or timestamp.hour not in SLOT_HOURS:
        return None
    if event == "schedule" and timestamp.minute < 30:
        return None
    return timestamp.replace(minute=0, second=0, microsecond=0)


def receipt_name(slot):
    return RECEIPT_PREFIX + slot.strftime("%Y%m%dT%H%MZ")


def already_validated(api, current, slot):
    artifacts = api("/actions/artifacts?" + urlencode({
        "name": receipt_name(slot), "per_page": 50,
    }))["artifacts"]
    for artifact in artifacts:
        source = artifact.get("workflow_run") or {}
        if (artifact.get("expired") or artifact.get("name") != receipt_name(slot)
                or source.get("id") in (None, current["id"])
                or source.get("head_repository_id") != current["repository"]["id"]
                or source.get("head_branch") != "main"
                or source.get("head_sha") != current["head_sha"]):
            continue
        run = api("/actions/runs/" + str(int(source["id"])))
        if (run["workflow_id"] == current["workflow_id"]
                and run["head_branch"] == "main"
                and run["head_sha"] == current["head_sha"]
                and run["event"] in APPLY_EVENTS
                and slot_for(run["created_at"], run["event"]) == slot
                and run["status"] == "completed" and run["conclusion"] == "success"
                and utc(artifact["created_at"]) >= slot
                and utc(artifact["created_at"]) < utc(run["updated_at"]) + timedelta(seconds=1)):
            return run["id"]
    return None


def verified_cut(stdout, slot):
    lines = [line[len(RESULT_PREFIX):] for line in stdout.splitlines()
             if line.startswith(RESULT_PREFIX)]
    if len(lines) != 1:
        return None
    try:
        result = json.loads(lines[0])
        cut = utc(result["source_cut_utc"])
        if (result["status"] == "applied" and result["checks"] == "counts_and_payload"
                and slot <= cut < slot + timedelta(hours=1)):
            return cut
    except (ValueError, TypeError, KeyError, AttributeError):
        pass
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", required=True, choices=("apply", "inspect"))
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args()
    event = os.environ["GITHUB_EVENT_NAME"]
    current_id = int(os.environ["GITHUB_RUN_ID"])
    slot = None
    if args.mode == "apply" and event in APPLY_EVENTS:
        # Only this helper sees the job token; its child never inherits it.
        token = os.environ.pop("GH_TOKEN", "")
        api_root = os.environ["GITHUB_API_URL"] + "/repos/" + os.environ["GITHUB_REPOSITORY"]

        def api(endpoint):
            if not token:
                raise ValueError("No GitHub job token")
            request = Request(api_root + endpoint, headers={
                "Authorization": "Bearer " + token,
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            })
            with urlopen(request, timeout=8) as response:
                return json.load(response)

        try:
            current = api("/actions/runs/" + str(current_id))
            if current["id"] != current_id or current["event"] != event:
                raise ValueError("Current run metadata mismatch")
            slot = slot_for(current["created_at"], event)
            if slot is not None and os.environ.get("FORCE_SYNC") != "true":
                previous = already_validated(api, current, slot)
                if previous is not None:
                    print("DR_SYNC_SKIPPED=" + json.dumps({
                        "slot_utc": slot.isoformat(), "validated_run_id": previous,
                        "reason": "slot_already_validated",
                    }), flush=True)
                    return 0
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            print("DR_SYNC_GATE: comprobante no verificable; ejecutar sincronización segura", flush=True)
    else:
        os.environ.pop("GH_TOKEN", None)

    import sys
    results = []
    # Use the unchanged production entry point, preserving the live logs.
    with subprocess.Popen([sys.executable, "sync_safe.py", "--mode", args.mode],
                          stdout=subprocess.PIPE, text=True) as child:
        for line in child.stdout:
            print(line, end="", flush=True)
            if line.startswith(RESULT_PREFIX):
                results.append(line)
        exit_code = child.wait()
    if exit_code != 0:
        return exit_code
    if slot is not None:
        cut = verified_cut("".join(results), slot)
        if cut is not None:
            args.receipt.write_text(json.dumps({
                "slot_utc": slot.isoformat(), "source_cut_utc": cut.isoformat(),
                "run_id": current_id, "checks": "counts_and_payload", "status": "applied",
            }) + "\n", encoding="utf-8")
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
                output.write("receipt_name=" + receipt_name(slot) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
