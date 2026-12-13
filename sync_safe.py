"""Non-destructive Railway -> Neon snapshot reconciliation. Secrets are never logged."""
import argparse
import hashlib
import io
import json
import os
import re
import socket
import ssl
import subprocess
import tempfile
from urllib.parse import unquote, urlsplit

import psycopg2
from psycopg2 import sql

TABLES = """organizaciones roles facultades planes features limites sedes programas profesores cursos salones usuarios clases alumnos ciclos ciclo_cursos ciclo_periodos ciclo_renovacion_jobs matriculas asistencia evaluaciones alumno_programa_progreso perfiles_facultades org_perfiles_facultades usuario_facultades_override usuario_sedes configuracion audit_log tabla_valores plan_features plan_limites org_feature_overrides org_limite_overrides audit_report_recipients ocupacion_report_recipients""".split()
SECURITY_TABLES = frozenset("usuarios roles facultades perfiles_facultades org_perfiles_facultades usuario_facultades_override usuario_sedes organizaciones plan_features org_feature_overrides".split())
MAX_ROWS = 150000
MAX_BATCH = 500
MAX_CSV_BYTES = 8_000_000
ID = re.compile(r"^[a-z_][a-z0-9_]*$")
STDS = dict(application_name="spattios-dr-sync-safe", connect_timeout=8)


class Guard(Exception):
    pass


def hashes(keys, source, target, immutable=False):
    """Copy missing and changed keys without ever producing a removal."""
    missing = source.keys() - target.keys()
    extra = target.keys() - source.keys()
    changed = {k for k in source.keys() & target.keys() if source[k] != target[k]}
    return sorted(missing | (set() if immutable else changed)), len(extra), (len(changed) if immutable else 0)


def topological(dependencies, original):
    result, visiting, done = [], set(), set()
    def visit(table):
        if table in done:
            return
        if table in visiting:
            raise Guard("Dependencia circular por revisar")
        visiting.add(table)
        for parent in sorted(dependencies[table]):
            if parent != table:
                visit(parent)
        visiting.remove(table)
        done.add(table)
        result.append(table)
    for name in original:
        visit(name)
    return result


def guarded_url(value, expectation, default_port):
    if not value or not re.fullmatch("[a-f0-9]{64}", expectation or ""):
        raise Guard("Falta la identidad esperada o la conexión")
    u = urlsplit(value)
    host = re.sub(r"-pooler(?=\.)", "", u.hostname or "", count=1)
    database = unquote(u.path.lstrip("/"))
    if u.scheme not in ("postgres", "postgresql") or not host or not u.username or not u.password or not ID.fullmatch(database):
        raise Guard("Formato de conexión no aceptado")
    calculated = hashlib.sha256(f"{host}:{u.port or default_port}/{database}".encode()).hexdigest()
    if calculated != expectation:
        raise Guard("El endpoint o la base no coinciden con la identidad aprobada")
    return dict(host=host, port=u.port or default_port, dbname=database, user=unquote(u.username), password=unquote(u.password))


def make_railway_ca(address, host, port, directory, fingerprint):
    if not re.fullmatch("[a-f0-9]{64}", fingerprint or ""):
        raise Guard("No se configuró la CA aprobada para Railway")
    proc = subprocess.run(
        [os.environ.get("DR_OPENSSL", "openssl"), "s_client", "-starttls", "postgres", "-showcerts", "-servername", host, "-connect", f"{address}:{port}"],
        input=b"", capture_output=True, timeout=10, check=False)
    certs = re.findall(rb"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", proc.stdout, re.S)
    # Se fija la CA persistente (certs[1]); el certificado del servidor (certs[0]) cambia en cada redeploy.
    # verify-full con esta CA sigue validando la cadena y el nombre del servidor.
    if len(certs) != 2 or hashlib.sha256(ssl.PEM_cert_to_DER_cert(certs[1].decode())).hexdigest() != fingerprint:
        raise Guard("La CA de Railway no coincide; no se enviaron credenciales")
    ca = os.path.join(directory, "ca.pem")
    with open(ca, "wb") as f:
        f.write(certs[1] + b"\n")
    return ca


def connect(directory):
    source = guarded_url(os.environ.get("RAILWAY_URL"), os.environ.get("RAILWAY_ID_SHA256"), 5432)
    target = guarded_url(os.environ.get("NEON_URL"), os.environ.get("NEON_ID_SHA256"), 5432)
    if not source["host"].endswith(".rlwy.net") or not target["host"].endswith(".neon.tech"):
        raise Guard("Se requieren Railway como origen y Neon como destino")
    address = socket.gethostbyname(source["host"])
    ca = make_railway_ca(address, source["host"], source["port"], directory, os.environ.get("RAILWAY_CA_SHA256"))
    ca_system = ssl.get_default_verify_paths().cafile
    if not ca_system:
        raise Guard("Certificados de verificación del sistema no disponibles")
    source.update(host="localhost", hostaddr=address, sslrootcert=ca, sslmode="verify-full")
    target.update(sslrootcert=ca_system, sslmode="verify-full")
    first = psycopg2.connect(**STDS, **source, options="-c timezone=UTC -c default_transaction_read_only=on -c statement_timeout=20000")
    try:
        second = psycopg2.connect(**STDS, **target, options="-c timezone=UTC -c statement_timeout=30000 -c lock_timeout=3500")
    except Exception:
        first.close()
        raise
    return first, second


def qualified(name):
    return sql.Identifier("public", name)


def contract(cur, table):
    cur.execute("""SELECT column_name,udt_schema,udt_name,is_nullable,is_generated,is_identity
        FROM information_schema.columns
        WHERE table_schema='public' AND table_name=%s ORDER BY column_name""", (table,))
    cols = cur.fetchall()
    cur.execute("""SELECT a.attname FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY o(attnum,pos)
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=o.attnum
        WHERE i.indisprimary AND n.nspname='public' AND c.relname=%s ORDER BY o.pos""", (table,))
    pk = tuple(row[0] for row in cur.fetchall())
    if not cols or not pk or any(x[4] != "NEVER" or x[5] == "YES" for x in cols):
        raise Guard("Tabla sin una clave compatible o con columnas derivadas")
    return cols, pk


def dependencies(cur, tables):
    cur.execute("""SELECT ch.relname, pa.relname FROM pg_constraint c
        JOIN pg_class ch ON ch.oid=c.conrelid JOIN pg_namespace n ON n.oid=ch.relnamespace
        JOIN pg_class pa ON pa.oid=c.confrelid JOIN pg_namespace pn ON pn.oid=pa.relnamespace
        WHERE c.contype='f' AND n.nspname='public' AND pn.nspname='public' AND ch.relname=ANY(%s)""", (tables,))
    graph = {t:set() for t in tables}
    external = set()
    for t, p in cur.fetchall():
        if p in graph:
            graph[t].add(p)
        else:
            external.add(p)
    return graph, external


def key_expr(pk, qualifier=None):
    cols = [sql.Identifier(*(qualifier, p) if qualifier else (p,)) for p in pk]
    return sql.SQL("jsonb_build_array({})::text").format(sql.SQL(",").join(cols))


def manifest(cur, t, pk):
    value = sql.SQL("(to_jsonb(x)-'id')") if t=="configuracion" and pk==("organizacion_id","clave") else sql.SQL("to_jsonb(x)")
    cur.execute(sql.SQL("SELECT {},md5({}::text) FROM {} x LIMIT %s").format(key_expr(pk,"x"),value,qualified(t)),(MAX_ROWS+1,))
    rows=cur.fetchall()
    if len(rows)>MAX_ROWS or len(dict(rows))!=len(rows):
        raise Guard("Manifiesto fuera del cupo o clave duplicada")
    return dict(rows)


class BoundedCSV(io.StringIO):
    def write(self, data):
        if self.tell()+len(data)>MAX_CSV_BYTES:
            raise Guard("Lote de datos fuera del límite")
        return super().write(data)


def changed_rows(source, target, table, cols, pk, keys):
    # Load changed rows only; no source row values go to disk or logs.
    target.execute("""SELECT count(*) FROM pg_trigger WHERE tgrelid=to_regclass(%s)
                   AND tgenabled<>'D' AND NOT tgisinternal""",("public."+table,))
    if target.fetchone()[0]:
        raise Guard("Disparador habilitado; se requiere revisar posibles efectos")
    temp = sql.Identifier("spt_sync_stage_"+table)
    columns=sql.SQL(",").join(map(sql.Identifier,cols))
    target.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DROP").format(temp,qualified(table)))
    for offset in range(0,len(keys),MAX_BATCH):
        batch=keys[offset:offset+MAX_BATCH]
        select=sql.SQL("SELECT {} FROM {} WHERE {}=ANY(%s)").format(columns,qualified(table),key_expr(pk))
        query=source.mogrify(select, (batch,)).decode()
        b=BoundedCSV()
        source.copy_expert("COPY ("+query+") TO STDOUT WITH CSV",b)
        b.seek(0)
        target.copy_expert(sql.SQL("COPY {} ({}) FROM STDIN WITH CSV").format(temp,columns),b)
        b.close()
    target.execute(sql.SQL("SELECT count(*) FROM {}").format(temp))
    if target.fetchone()[0]!=len(keys):
        raise Guard("No llegaron todas las filas seleccionadas")
    if table=="configuracion":
        # A seeded ID can differ without making this a different config item.
        # Only update keys already present in both DBs, preserving Neon IDs.
        assignments=sql.SQL(",").join(sql.SQL("{}=s.{}").format(sql.Identifier(c),sql.Identifier(c)) for c in cols if c not in (*pk,"id"))
        target.execute(sql.SQL("UPDATE {} AS d SET {} FROM {} s WHERE d.organizacion_id=s.organizacion_id AND d.clave=s.clave").format(qualified(table),assignments,temp))
        if target.rowcount!=len(keys):
            raise Guard("Faltan claves de configuración; no se generaron IDs nuevos")
        target.execute(sql.SQL("SELECT count(*) FROM {} s LEFT JOIN {} d ON d.organizacion_id=s.organizacion_id AND d.clave=s.clave WHERE to_jsonb(s)-'id' IS DISTINCT FROM to_jsonb(d)-'id'").format(temp,qualified(table)))
        if target.fetchone()[0]:
            raise Guard("Contenido de configuración no coincide")
        return
    assignments=sql.SQL(",").join(sql.SQL("{}=excluded.{}").format(sql.Identifier(c),sql.Identifier(c)) for c in cols if c not in pk)
    conflict=sql.SQL("DO NOTHING") if table=="audit_log" or not assignments.as_string(target) else sql.SQL("DO UPDATE SET {} WHERE to_jsonb(d) IS DISTINCT FROM to_jsonb(excluded)").format(assignments)
    target.execute(sql.SQL("INSERT INTO {} AS d ({}) SELECT {} FROM {} WHERE TRUE ON CONFLICT ({}) {}").format(
        qualified(table),columns,columns,temp,sql.SQL(",").join(map(sql.Identifier,pk)),conflict))
    if target.rowcount!=len(keys):
        raise Guard("La cantidad insertada o actualizada no coincide")
    target.execute(sql.SQL("SELECT count(*) FROM {} s LEFT JOIN {} d ON {}={} WHERE to_jsonb(s) IS DISTINCT FROM to_jsonb(d)").format(temp,qualified(table),key_expr(pk,"s"),key_expr(pk,"d")))
    if target.fetchone()[0]:
        raise Guard("Verificación de contenido posterior no pasó")


def align(cur, table, pk):
    if pk!=("id",):
        return False
    cur.execute("""SELECT n.nspname,c.relname,s.seqincrement,s.seqmax,s.seqcache,s.seqcycle
        FROM pg_sequence s JOIN pg_class c ON c.oid=s.seqrelid JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE c.oid=pg_get_serial_sequence(%s,'id')::regclass""",("public."+table,))
    item=cur.fetchone()
    if not item:
        return False
    namespace,name,step,limit,cache,cycle=item
    if namespace!="public" or (step,cache,cycle)!=(1,1,False):
        raise Guard("Secuencia con configuración no prevista")
    sequence=sql.Identifier(namespace,name)
    cur.execute(sql.SQL("SELECT max(id)::bigint FROM {}").format(qualified(table)))
    mx=cur.fetchone()[0]
    cur.execute(sql.SQL("SELECT last_value,is_called FROM {}").format(sequence))
    value,called=cur.fetchone()
    if mx is None or value+int(called)>mx:
        return False
    cur.execute(sql.SQL("ALTER SEQUENCE {} CACHE 1").format(sequence))
    cur.execute(sql.SQL("SELECT last_value,is_called FROM {}").format(sequence))
    value,called=cur.fetchone()
    if value+int(called)>mx:
        return False
    if mx>=limit-1:
        raise Guard("Secuencia cerca del límite")
    cur.execute(sql.SQL("ALTER SEQUENCE {} RESTART WITH {}").format(sequence,sql.Literal(mx+1)))
    cur.execute(sql.SQL("SELECT last_value,is_called FROM {}").format(sequence))
    if cur.fetchone()!=(mx+1,False):
        raise Guard("No se pudo comprobar el siguiente ID")
    return True


def sync(src,dst,mode,tables=TABLES):
    src.set_session(isolation_level="REPEATABLE READ",readonly=True)
    dst.set_session(isolation_level="REPEATABLE READ",readonly=(mode=="inspect"))
    sc,dc=src.cursor(),dst.cursor()
    sc.execute("SHOW transaction_read_only")
    if sc.fetchone()!=("on",):
        raise Guard("Origen de solo lectura no verificado")
    sc.execute("SELECT transaction_timestamp()")
    cutoff=sc.fetchone()[0]
    if mode!="inspect":
        dc.execute("SELECT pg_try_advisory_xact_lock(193778511,61611)")
        if dc.fetchone()!=(True,):
            raise Guard("Ya hay otro lote en curso")
        dc.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE NOWAIT").format(sql.SQL(",").join(qualified(t) for t in sorted(tables))))
    g,external=dependencies(sc,tables)
    dg,de=dependencies(dc,tables)
    if g!=dg or external!=de:
        raise Guard("Las dependencias del esquema no coinciden")
    # This existing bidirectional FK pair is permitted only with the
    # database constraints intact. New mutually dependent rows stop the
    # entire transaction; no disabling of triggers or temporary NULLs.
    g_for_order={k:set(v) for k,v in g.items()}
    if "profesores" in g and "usuarios" in g:
        if "usuarios" not in g["profesores"] or "profesores" not in g["usuarios"]:
            raise Guard("Cambió la relación entre profesores y usuarios")
        g_for_order["profesores"].discard("usuarios")
    order=topological(g_for_order,tables)
    total=0
    retained={}
    audit_drifts={}
    op={"table":None}
    try:
        for t in order:
            op["table"]=t
            source_contract=contract(sc,t)
            dest_contract=contract(dc,t)
            if source_contract!=dest_contract:
                raise Guard("El contrato de columnas o la clave no coincide")
            cols,pk=source_contract
            if t=="configuracion":
                pk=("organizacion_id","clave")
                for cur in (sc,dc):
                    cur.execute("""SELECT count(*) FROM pg_constraint WHERE conrelid='public.configuracion'::regclass
                      AND contype='u' AND pg_get_constraintdef(oid)='UNIQUE (organizacion_id, clave)'""")
                    if cur.fetchone()!=(1,):
                        raise Guard("No se verificó la clave de negocio de configuración")
            s,tgt=manifest(sc,t,pk),manifest(dc,t,pk)
            if t=="configuracion" and (s.keys()-tgt.keys()):
                raise Guard("Configuraciones nuevas sin ID equivalente requieren revisión")
            keys,extra,immut=hashes(pk,s,tgt,t=="audit_log")
            if extra:
                retained[t]=extra
            if immut:
                audit_drifts[t]=immut
            total+=len(keys)
            if mode!="inspect":
                if keys:
                    changed_rows(sc,dc,t,[x[0] for x in cols],pk,keys)
                align(dc,t,pk)
            print(f"{t}: candidatos={len(keys)} exclusivos_en_neon={extra} divergencia_inmutable={immut}",flush=True)
    except Guard as e:
        raise Guard(f"{op['table']}: {e}") from None
    if mode=="apply":
        dst.commit()
    else:
        dst.rollback()
    src.rollback()
    result={"status":"applied" if mode=="apply" else "verified_without_commit",
            "source_cut_utc":cutoff.isoformat(),"candidates":total,
            "extra_retained":retained,"immutable_conflicts":audit_drifts,
            "external_fk_tables":sorted(external),"checks":"counts_and_payload",
            "failover_requires_review":bool(audit_drifts or retained.keys() & SECURITY_TABLES or external)}
    print("DR_SYNC_RESULT="+json.dumps(result,sort_keys=True),flush=True)
    return result


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--mode",choices=("inspect","rollback","apply"),default="inspect")
    args=p.parse_args()
    src=dst=None
    try:
        with tempfile.TemporaryDirectory(prefix="spt-railway-ca-") as d:
            src,dst=connect(d)
            sync(src,dst,args.mode)
    except Guard as e:
        print("DR_SYNC_STOP:",e,flush=True)
        return 1
    except psycopg2.Error as e:
        print("DR_SYNC_STOP: SQLSTATE",e.pgcode or "connection_failed",flush=True)
        return 1
    except Exception:
        print("DR_SYNC_STOP: validación local o red",flush=True)
        return 1
    finally:
        if src:src.close()
        if dst:dst.close()
    return 0


if __name__=="__main__":
    raise SystemExit(main())
