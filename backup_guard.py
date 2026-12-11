"""A budget-capped Neon copy. Existing branches are never expired or deleted."""
import argparse
import datetime as dt
import json
import os
import re
import urllib.error
import urllib.request


class Refuse(Exception):
    pass


def plan(rows, parent, name, cap):
    central = [b for b in rows if b.get("id") == parent and b.get("name") == "production" and not b.get("parent_id")]
    if len(central) != 1:
        raise Refuse("No se verificó la rama raíz de contingencia")
    found = [b for b in rows if b.get("name") == name]
    if found:
        if len(found) != 1 or found[0].get("parent_id") != parent or not found[0].get("expires_at"):
            raise Refuse("Colisión con copia que no coincide")
        return "verified_existing"
    if len(rows) >= cap:
        return "no_included_capacity"
    return "would_create"


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--apply", action="store_true")
    args=p.parse_args()
    proj=os.environ.get("PROJECT_ID","")
    parent=os.environ.get("PARENT_BRANCH","")
    key=os.environ.get("NEON_API_KEY","")
    cap=int(os.environ.get("NEON_BACKUP_BRANCH_CAP","10"))
    if not re.fullmatch(r"[a-z0-9-]+",proj) or not re.fullmatch(r"br-[a-z0-9-]+",parent) or not key or cap<1:
        raise Refuse("Parámetros insuficientes")
    site=f"https://console.neon.tech/api/v2/projects/{proj}/branches"
    class SafeHost(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            raise Refuse("Redirección inesperada de la API")
    opener=urllib.request.build_opener(SafeHost)
    def request(method, body=None):
        if method not in ("GET","POST"):
            raise Refuse("Método no admitido")
        h={"Authorization":"Bearer "+key,"Content-Type":"application/json"}
        data=json.dumps(body).encode() if body is not None else None
        q=urllib.request.Request(site, headers=h, data=data, method=method)
        with opener.open(q,timeout=12) as response:
            return json.load(response)
    now=dt.datetime.now(dt.timezone.utc)
    name="dr-guardado-"+now.date().isoformat()
    before=request("GET")
    if (before.get("pagination") or {}).get("cursor"):
        raise Refuse("Inventario incompleto; no se creará nada")
    rows=before["branches"]
    outcome=plan(rows,parent,name,cap)
    print("BACKUP_GUARD="+json.dumps({"status":outcome,"branches":len(rows),"cap":cap}),flush=True)
    if outcome!="would_create" or not args.apply:
        return 0 if outcome!="no_included_capacity" else 2
    expire=(now+dt.timedelta(hours=26)).isoformat(timespec="seconds").replace("+00:00","Z")
    # The API omits compute when endpoints are not requested.
    q=request("POST",{"branch":{"name":name,"parent_id":parent,"expires_at":expire}})
    branch=q["branch"]
    if q.get("endpoints") or branch.get("parent_id")!=parent or branch.get("expires_at")!=expire or branch.get("name")!=name:
        raise Refuse("La copia no cumple el contrato esperado; revisar sin repetir")
    print("BACKUP_GUARD=verified_new",flush=True)
    return 0


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except Refuse as e:
        print("BACKUP_STOP:",e,flush=True)
        raise SystemExit(1)
    except (KeyError, ValueError, urllib.error.URLError):
        print("BACKUP_STOP: la comprobación de inventario o API falló",flush=True)
        raise SystemExit(1)
