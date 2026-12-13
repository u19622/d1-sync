"""Disparo del sync D1 desde un cron de Railway.

Corre a las 7, 11, 15, 19 y 23 hora de Lima. Pide a GitHub una corrida del
workflow sync-safe.yml en main (modo apply: lee Railway, escribe solo en Neon,
sin borrados). No toca bases de datos: solo llama a la API de GitHub.

Sale con código 1 (alerta) si la última corrida automática exitosa tiene más
horas de las esperadas (5 h de día; 9 h en la corrida de las 7 a. m., que viene
después de la pausa de la noche), o si GitHub no acepta el disparo.
"""
import datetime as dt
import json
import os
import sys
import urllib.request

REPO = "u19622/d1-sync"
WORKFLOW = "sync-safe.yml"
MAX_HOURS = 5
MAX_HOURS_AFTER_NIGHT = 9
FIRST_RUN_UTC_HOUR = 12  # 7:00 a. m. en Lima (UTC-5)
API = "https://api.github.com"


def call(method, path, token, body=None):
    req = urllib.request.Request(
        API + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
                 "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "d1-sync-trigger"})
    with urllib.request.urlopen(req, timeout=20) as r:
        raw = r.read()
        return r.status, (json.loads(raw) if raw else None)


def hours_since_last_success(runs, now):
    """Horas desde la última corrida automática exitosa (programada o disparada); None si no hay."""
    times = [dt.datetime.fromisoformat(r["created_at"].replace("Z", "+00:00"))
             for r in runs
             if r.get("conclusion") == "success" and r.get("event") in ("schedule", "workflow_dispatch")]
    return None if not times else (now - max(times)).total_seconds() / 3600


def allowed_hours(now):
    return MAX_HOURS_AFTER_NIGHT if now.hour == FIRST_RUN_UTC_HOUR else MAX_HOURS


def main():
    token = os.environ.get("GITHUB_DISPATCH_TOKEN")
    if not token:
        print("ALERTA: falta GITHUB_DISPATCH_TOKEN")
        return 1
    _, data = call("GET", f"/repos/{REPO}/actions/workflows/{WORKFLOW}/runs?branch=main&per_page=30", token)
    now = dt.datetime.now(dt.timezone.utc)
    age = hours_since_last_success(data.get("workflow_runs", []), now)
    limit = allowed_hours(now)
    status, _ = call("POST", f"/repos/{REPO}/actions/workflows/{WORKFLOW}/dispatches", token, {"ref": "main"})
    print(f"Disparo enviado (HTTP {status}). Horas desde la última corrida exitosa: {age if age is None else round(age, 1)}")
    if status != 204:
        print("ALERTA: GitHub no aceptó el disparo")
        return 1
    if age is None or age > limit:
        print(f"ALERTA: más de {limit} h sin una corrida automática exitosa")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
