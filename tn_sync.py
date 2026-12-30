"""
tn_sync.py — Tienda Nube → BigQuery (catálogo y ventas)

Crea y mantiene tres tablas en el dataset:
  tn_ordenes      una fila por orden
  tn_orden_items  una fila por línea de la orden (acá está el SKU)
  tn_productos    catálogo: una fila por variante

Es incremental: usa updated_at_min con la última fecha de actualización
que ya tenga BigQuery, así cada corrida trae solo lo que cambió.

Variables de entorno
  TN_STORE_ID     id de la tienda (lo devuelve el OAuth como user_id)
  TN_TOKEN        access token de la app
  TN_APP_NOMBRE   texto para el User-Agent, obligatorio en esta API
                  ej: "Ganga Home Sync (lucas.barranco@gangahome.com.ar)"
  GCP_PROJECT_ID  default mercado-libre-ganga
  BQ_DATASET      default ganga_home
  BQ_LOCATION     default southamerica-east1
  TN_DIAS         ventana inicial si la tabla está vacía (default 540)
"""

import os
import sys
import time
import datetime as dt

import requests
from google.cloud import bigquery
from google.cloud.bigquery import SchemaField as F

API = "https://api.tiendanube.com/2025-03"

STORE = os.environ.get("TN_STORE_ID", "").strip()
TOKEN = os.environ.get("TN_TOKEN", "").strip()
AGENTE = os.environ.get("TN_APP_NOMBRE", "Ganga Home Sync (sin-contacto)").strip()
PROYECTO = os.environ.get("GCP_PROJECT_ID", "mercado-libre-ganga")
DATASET = os.environ.get("BQ_DATASET", "ganga_home")
LOCATION = os.environ.get("BQ_LOCATION", "southamerica-east1")
DIAS_INICIAL = int(os.environ.get("TN_DIAS", "540"))

PER_PAGE = 200
PAUSA = 0.5          # 2 req/s, que es lo que larga el balde de la API


def log(msg):
    print("[tn] %s" % msg, flush=True)


# ───────────────────────── API ─────────────────────────
def _get(ruta, params=None, intentos=5):
    url = "%s/%s/%s" % (API, STORE, ruta.lstrip("/"))
    cab = {
        "Authentication": "bearer %s" % TOKEN,   # compatibilidad vieja
        "Authorization": "Bearer %s" % TOKEN,
        "User-Agent": AGENTE,
        "Content-Type": "application/json; charset=utf-8",
    }
    for i in range(intentos):
        r = requests.get(url, headers=cab, params=params, timeout=60)
        if r.status_code == 429:
            espera = int(r.headers.get("x-rate-limit-reset", "2000")) / 1000.0
            log("429 en %s, espero %.1fs" % (ruta, espera))
            time.sleep(min(espera + 0.5, 30))
            continue
        if r.status_code == 404:
            return []
        if r.status_code >= 500:
            time.sleep(2 * (i + 1))
            continue
        if not r.ok:
            raise RuntimeError("HTTP %s en %s: %s" % (r.status_code, ruta, r.text[:300]))
        time.sleep(PAUSA)
        return r.json()
    raise RuntimeError("no se pudo leer %s despues de %d intentos" % (ruta, intentos))


def paginar(ruta, params):
    """Recorre todas las páginas de un endpoint y va devolviendo los items."""
    p = dict(params or {})
    p["per_page"] = PER_PAGE
    pagina = 1
    while True:
        p["page"] = pagina
        datos = _get(ruta, p)
        if not isinstance(datos, list) or not datos:
            return
        for x in datos:
            yield x
        if len(datos) < PER_PAGE:
            return
        pagina += 1
        if pagina > 200:            # tope de seguridad: 40.000 registros
            log("corte por tope de paginas en %s" % ruta)
            return


# ─────────────────────── helpers ───────────────────────
def num(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def ent(x, default=0):
    try:
        return int(x)
    except (TypeError, ValueError):
        return default


def txt(x):
    if x is None:
        return None
    s = str(x).strip()
    return s or None


def fecha_de(ts):
    """'2026-12-30T10:11:12+0000' → '2026-12-30'"""
    s = txt(ts)
    return s[:10] if s else None


def ts_de(ts):
    """Normaliza a un timestamp que BigQuery acepta."""
    s = txt(ts)
    if not s:
        return None
    s = s.replace("T", " ")
    if "+" in s[10:]:
        s = s[: s.rindex("+")]
    elif s.endswith("Z"):
        s = s[:-1]
    return s.strip()


def idioma(v):
    """Varios campos vienen como dict por idioma: {'es': 'Remera'}."""
    if isinstance(v, dict):
        for k in ("es", "es_AR", "pt", "en"):
            if v.get(k):
                return str(v[k])
        for val in v.values():
            if val:
                return str(val)
        return None
    return txt(v)


# ─────────────────────── esquemas ──────────────────────
ESQ_ORDENES = [
    F("fecha", "DATE"), F("orden_id", "STRING"), F("numero", "INT64"),
    F("estado", "STRING"), F("estado_pago", "STRING"), F("estado_envio", "STRING"),
    F("subtotal", "NUMERIC"), F("descuento", "NUMERIC"), F("total", "NUMERIC"),
    F("moneda", "STRING"), F("gateway", "STRING"), F("canal", "STRING"),
    F("provincia", "STRING"), F("ciudad", "STRING"),
    F("cliente_id", "STRING"), F("cliente_email", "STRING"),
    F("unidades", "INT64"), F("lineas", "INT64"),
    F("fecha_creacion", "TIMESTAMP"), F("fecha_actualizacion", "TIMESTAMP"),
    F("fecha_pago", "TIMESTAMP"), F("fecha_cancelacion", "TIMESTAMP"),
    F("_sync_ts", "TIMESTAMP"),
]

ESQ_ITEMS = [
    F("fecha", "DATE"), F("orden_id", "STRING"), F("linea", "INT64"),
    F("producto_id", "STRING"), F("variante_id", "STRING"), F("sku", "STRING"),
    F("titulo", "STRING"), F("cantidad", "INT64"),
    F("precio_unitario", "NUMERIC"), F("total_linea", "NUMERIC"),
    F("estado_orden", "STRING"), F("_sync_ts", "TIMESTAMP"),
]

ESQ_PRODUCTOS = [
    F("producto_id", "STRING"), F("variante_id", "STRING"), F("sku", "STRING"),
    F("nombre", "STRING"), F("variante", "STRING"), F("categoria", "STRING"),
    F("precio", "NUMERIC"), F("precio_promocional", "NUMERIC"), F("precio_costo", "NUMERIC"),
    F("stock", "INT64"), F("peso", "NUMERIC"), F("publicado", "BOOL"),
    F("url", "STRING"),
    F("fecha_creacion", "TIMESTAMP"), F("fecha_actualizacion", "TIMESTAMP"),
    F("_sync_ts", "TIMESTAMP"),
]

TABLAS = {
    "tn_ordenes": (ESQ_ORDENES, ["orden_id"], "fecha"),
    "tn_orden_items": (ESQ_ITEMS, ["orden_id", "linea"], "fecha"),
    "tn_productos": (ESQ_PRODUCTOS, ["producto_id", "variante_id"], None),
}


# ──────────────────────── BigQuery ─────────────────────
def asegurar_tabla(cli, nombre):
    esquema, _, particion = TABLAS[nombre]
    ref = "%s.%s.%s" % (PROYECTO, DATASET, nombre)
    try:
        cli.get_table(ref)
        return ref
    except Exception:
        pass
    t = bigquery.Table(ref, schema=esquema)
    if particion:
        t.time_partitioning = bigquery.TimePartitioning(field=particion)
    cli.create_table(t)
    log("tabla creada: %s" % nombre)
    return ref


def merge(cli, nombre, filas):
    if not filas:
        log("%s: sin filas nuevas" % nombre)
        return 0
    esquema, claves, _ = TABLAS[nombre]
    destino = asegurar_tabla(cli, nombre)
    tmp = "%s.%s._tmp_%s" % (PROYECTO, DATASET, nombre)

    cfg = bigquery.LoadJobConfig(schema=esquema, write_disposition="WRITE_TRUNCATE")
    cli.load_table_from_json(filas, tmp, job_config=cfg, location=LOCATION).result()

    cols = [f.name for f in esquema]
    on = " AND ".join("T.%s = S.%s" % (k, k) for k in claves)
    setea = ", ".join("T.%s = S.%s" % (c, c) for c in cols if c not in claves)
    sql = (
        "MERGE `%s` T USING (SELECT * FROM `%s`) S ON %s "
        "WHEN MATCHED THEN UPDATE SET %s "
        "WHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)"
    ) % (destino, tmp, on, setea,
         ", ".join(cols), ", ".join("S." + c for c in cols))
    cli.query(sql, location=LOCATION).result()
    cli.delete_table(tmp, not_found_ok=True)
    log("%s: %d filas" % (nombre, len(filas)))
    return len(filas)


def watermark(cli, nombre, campo="fecha_actualizacion"):
    """Última fecha de actualización que ya está cargada."""
    try:
        ref = "%s.%s.%s" % (PROYECTO, DATASET, nombre)
        cli.get_table(ref)
        q = "SELECT MAX(%s) m FROM `%s`" % (campo, ref)
        for fila in cli.query(q, location=LOCATION).result():
            if fila.m:
                return fila.m
    except Exception:
        pass
    return None


# ──────────────────────── extracción ───────────────────
def traer_ordenes(cli):
    desde = watermark(cli, "tn_ordenes")
    if desde:
        # un día de solape, por si alguna orden se actualizó justo en el corte
        inicio = (desde - dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S")
        log("ordenes desde %s (incremental)" % inicio)
    else:
        inicio = (dt.datetime.utcnow() - dt.timedelta(days=DIAS_INICIAL)).strftime("%Y-%m-%dT%H:%M:%S")
        log("ordenes desde %s (carga inicial de %d dias)" % (inicio, DIAS_INICIAL))

    ahora = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    ordenes, items = [], []

    for o in paginar("orders", {"updated_at_min": inicio, "status": "any"}):
        oid = str(o.get("id"))
        f = fecha_de(o.get("created_at"))
        prods = o.get("products") or []
        env = o.get("shipping_address") or {}
        cli_ = o.get("customer") or {}
        unidades = sum(ent(p.get("quantity")) for p in prods)

        ordenes.append({
            "fecha": f,
            "orden_id": oid,
            "numero": ent(o.get("number")),
            "estado": txt(o.get("status")),
            "estado_pago": txt(o.get("payment_status")),
            "estado_envio": txt(o.get("shipping_status")),
            "subtotal": num(o.get("subtotal")),
            "descuento": num(o.get("discount")),
            "total": num(o.get("total")),
            "moneda": txt(o.get("currency")),
            "gateway": txt(o.get("gateway_name") or o.get("gateway")),
            "canal": txt(o.get("storefront")),
            "provincia": txt(env.get("province")),
            "ciudad": txt(env.get("city") or env.get("locality")),
            "cliente_id": txt((cli_ or {}).get("id")),
            "cliente_email": txt(o.get("contact_email") or (cli_ or {}).get("email")),
            "unidades": unidades,
            "lineas": len(prods),
            "fecha_creacion": ts_de(o.get("created_at")),
            "fecha_actualizacion": ts_de(o.get("updated_at")),
            "fecha_pago": ts_de(o.get("paid_at")),
            "fecha_cancelacion": ts_de(o.get("cancelled_at")),
            "_sync_ts": ahora,
        })

        for n, p in enumerate(prods, start=1):
            cant = ent(p.get("quantity"))
            precio = num(p.get("price"))
            items.append({
                "fecha": f,
                "orden_id": oid,
                "linea": n,
                "producto_id": txt(p.get("product_id")),
                "variante_id": txt(p.get("variant_id")),
                "sku": txt(p.get("sku")),
                "titulo": idioma(p.get("name")),
                "cantidad": cant,
                "precio_unitario": precio,
                "total_linea": precio * cant,
                "estado_orden": txt(o.get("status")),
                "_sync_ts": ahora,
            })

    merge(cli, "tn_ordenes", ordenes)
    merge(cli, "tn_orden_items", items)
    return len(ordenes), len(items)


def traer_productos(cli):
    ahora = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    filas = []
    for p in paginar("products", {}):
        pid = str(p.get("id"))
        nombre = idioma(p.get("name"))
        cats = p.get("categories") or []
        categoria = idioma(cats[0].get("name")) if cats and isinstance(cats[0], dict) else None
        publicado = bool(p.get("published"))
        url = None
        if isinstance(p.get("canonical_url"), dict):
            url = idioma(p.get("canonical_url"))
        else:
            url = txt(p.get("canonical_url"))

        for v in (p.get("variants") or []):
            stock = v.get("stock")
            filas.append({
                "producto_id": pid,
                "variante_id": str(v.get("id")),
                "sku": txt(v.get("sku")),
                "nombre": nombre,
                "variante": idioma(v.get("values")[0].get("name")) if v.get("values") else None,
                "categoria": categoria,
                "precio": num(v.get("price")),
                "precio_promocional": num(v.get("promotional_price")) or None,
                "precio_costo": num(v.get("cost")) or None,
                "stock": None if stock is None else ent(stock),
                "peso": num(v.get("weight")) or None,
                "publicado": publicado,
                "url": url,
                "fecha_creacion": ts_de(p.get("created_at")),
                "fecha_actualizacion": ts_de(v.get("updated_at") or p.get("updated_at")),
                "_sync_ts": ahora,
            })
    merge(cli, "tn_productos", filas)
    return len(filas)


def main():
    if not STORE or not TOKEN:
        log("faltan TN_STORE_ID o TN_TOKEN")
        sys.exit(2)
    log("tienda %s · proyecto %s · dataset %s" % (STORE, PROYECTO, DATASET))
    cli = bigquery.Client(project=PROYECTO, location=LOCATION)

    errores = []
    try:
        n_prod = traer_productos(cli)
        log("catalogo: %d variantes" % n_prod)
    except Exception as e:
        errores.append("productos: %s" % e)
        log("productos fallo: %s" % e)
    try:
        n_o, n_i = traer_ordenes(cli)
        log("ventas: %d ordenes, %d lineas" % (n_o, n_i))
    except Exception as e:
        errores.append("ordenes: %s" % e)
        log("ordenes fallo: %s" % e)

    if errores:
        log("termino con errores: %s" % " | ".join(errores))
        sys.exit(1)
    log("listo")


if __name__ == "__main__":
    main()
