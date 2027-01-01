"""
odoo_ventas.py — Ventas de Odoo → BigQuery

Trae los pedidos de venta de Odoo con su detalle por línea y SKU, que es
donde caen las ventas de Tienda Nube. Deja dos tablas en el dataset:

  odoo_ventas        una fila por pedido
  odoo_venta_lineas  una fila por línea (acá está el SKU)

Cada pedido guarda el equipo de ventas y el origen, que es lo que permite
separar canal por canal (Tienda Nube, Mercado Libre, mostrador, etc.).

Primera corrida recomendada:
    ODOO_SOLO_DESCUBRIR=1 python odoo_ventas.py
No escribe nada: lista los equipos de venta y cuántos pedidos tiene cada uno,
para ver con qué nombre entra Tienda Nube antes de cargar.

Variables de entorno (las mismas que ya usa el pipeline de ML)
  ODOO_URL        https://miempresa.odoo.com
  ODOO_DB         nombre de la base
  ODOO_USUARIO    usuario
  ODOO_API_KEY    API key del usuario
  GCP_PROJECT_ID  default mercado-libre-ganga
  BQ_DATASET      default ganga_home
  BQ_LOCATION     default southamerica-east1
  ODOO_DIAS       ventana inicial en días si la tabla está vacía (default 180)
  ODOO_ESTADOS    estados a traer, separados por coma (default sale,done)
"""

import os
import sys
import datetime as dt
import xmlrpc.client

from google.cloud import bigquery
from google.cloud.bigquery import SchemaField as F

URL = os.environ.get("ODOO_URL", "").rstrip("/")
DB = os.environ.get("ODOO_DB", "")
USUARIO = os.environ.get("ODOO_USUARIO", "")
API_KEY = "".join(c for c in os.environ.get("ODOO_API_KEY", "") if c.isprintable()).strip()

PROYECTO = os.environ.get("GCP_PROJECT_ID", "mercado-libre-ganga")
DATASET = os.environ.get("BQ_DATASET", "ganga_home")
LOCATION = os.environ.get("BQ_LOCATION", "southamerica-east1")
DIAS_INICIAL = int(os.environ.get("ODOO_DIAS", "180"))
ESTADOS = [e.strip() for e in os.environ.get("ODOO_ESTADOS", "sale,done").split(",") if e.strip()]
SOLO_DESCUBRIR = os.environ.get("ODOO_SOLO_DESCUBRIR", "") not in ("", "0", "false", "no")

LOTE = 500


def log(msg):
    print("[odoo] %s" % msg, flush=True)


# ───────────────────────── Odoo ─────────────────────────
class Odoo:
    def __init__(self):
        if not (URL and DB and USUARIO and API_KEY):
            raise RuntimeError("faltan ODOO_URL / ODOO_DB / ODOO_USUARIO / ODOO_API_KEY")
        comun = xmlrpc.client.ServerProxy("%s/xmlrpc/2/common" % URL, allow_none=True)
        self.uid = comun.authenticate(DB, USUARIO, API_KEY, {})
        if not self.uid:
            raise RuntimeError("Odoo rechazo el usuario o la API key")
        self.mod = xmlrpc.client.ServerProxy("%s/xmlrpc/2/object" % URL, allow_none=True)
        log("conectado a %s (uid %s)" % (URL, self.uid))

    def buscar(self, modelo, dominio, campos, limite=LOTE, desplaz=0, orden=None):
        opciones = {"fields": campos, "limit": limite, "offset": desplaz}
        if orden:
            opciones["order"] = orden
        return self.mod.execute_kw(DB, self.uid, API_KEY, modelo, "search_read",
                                   [dominio], opciones)

    def contar(self, modelo, dominio):
        return self.mod.execute_kw(DB, self.uid, API_KEY, modelo, "search_count", [dominio])

    def todos(self, modelo, dominio, campos, orden="id asc"):
        """Pagina el search_read hasta traer todo."""
        desplaz = 0
        while True:
            filas = self.buscar(modelo, dominio, campos, LOTE, desplaz, orden)
            if not filas:
                return
            for f in filas:
                yield f
            if len(filas) < LOTE:
                return
            desplaz += LOTE


# ──────────────────────── helpers ───────────────────────
def m2o_id(v):
    """Un many2one viene como [id, 'nombre'] o False."""
    if isinstance(v, (list, tuple)) and v:
        return str(v[0])
    return None


def m2o_nombre(v):
    if isinstance(v, (list, tuple)) and len(v) > 1:
        return str(v[1])
    return None


def num(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def txt(x):
    if x is None or x is False:
        return None
    s = str(x).strip()
    return s or None


def fecha_de(v):
    s = txt(v)
    return s[:10] if s else None


def ts_de(v):
    s = txt(v)
    return s.replace("T", " ") if s else None


def canal_de(pedido):
    """El conector de Tienda Nube marca sus pedidos con is_tn_order."""
    if pedido.get("is_tn_order"):
        return "Tienda Nube"
    equipo = m2o_nombre(pedido.get("team_id"))
    j = " ".join([x or "" for x in (equipo, txt(pedido.get("origin")))]).lower()
    if "meli" in j or "mercado" in j:
        return "Mercado Libre"
    if "mostrador" in j or "local" in j or "pos" in j:
        return "Mostrador"
    return equipo or "Sin canal"


# ─────────────────────── esquemas ──────────────────────
ESQ_VENTAS = [
    F("fecha", "DATE"), F("pedido_id", "STRING"), F("numero", "STRING"),
    F("estado", "STRING"), F("canal", "STRING"), F("equipo", "STRING"),
    F("origen", "STRING"), F("referencia_cliente", "STRING"),
    F("es_tn", "BOOL"), F("tn_numero", "STRING"), F("tn_order_id", "STRING"),
    F("tn_estado", "STRING"), F("tienda", "STRING"),
    F("tn_costo_envio", "NUMERIC"), F("tn_descuento", "NUMERIC"),
    F("tn_estado_envio", "STRING"),
    F("cliente_id", "STRING"), F("cliente", "STRING"),
    F("subtotal", "NUMERIC"), F("impuestos", "NUMERIC"), F("total", "NUMERIC"),
    F("moneda", "STRING"), F("estado_factura", "STRING"),
    F("unidades", "NUMERIC"), F("lineas", "INT64"),
    F("fecha_pedido", "TIMESTAMP"), F("fecha_modificacion", "TIMESTAMP"),
    F("_sync_ts", "TIMESTAMP"),
]

ESQ_LINEAS = [
    F("fecha", "DATE"), F("pedido_id", "STRING"), F("linea_id", "STRING"),
    F("canal", "STRING"), F("producto_id", "STRING"), F("sku", "STRING"),
    F("producto", "STRING"), F("descripcion", "STRING"),
    F("cantidad", "NUMERIC"), F("precio_unitario", "NUMERIC"),
    F("subtotal", "NUMERIC"), F("total", "NUMERIC"),
    F("estado_pedido", "STRING"), F("_sync_ts", "TIMESTAMP"),
]

TABLAS = {
    "odoo_ventas": (ESQ_VENTAS, ["pedido_id"], "fecha"),
    "odoo_venta_lineas": (ESQ_LINEAS, ["linea_id"], "fecha"),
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
    sql = ("MERGE `%s` T USING (SELECT * FROM `%s`) S ON %s "
           "WHEN MATCHED THEN UPDATE SET %s "
           "WHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)") % (
        destino, tmp, on, setea, ", ".join(cols), ", ".join("S." + c for c in cols))
    cli.query(sql, location=LOCATION).result()
    cli.delete_table(tmp, not_found_ok=True)
    log("%s: %d filas" % (nombre, len(filas)))
    return len(filas)


def watermark(cli, nombre, campo="fecha_modificacion"):
    try:
        ref = "%s.%s.%s" % (PROYECTO, DATASET, nombre)
        cli.get_table(ref)
        for fila in cli.query("SELECT MAX(%s) m FROM `%s`" % (campo, ref), location=LOCATION).result():
            if fila.m:
                return fila.m
    except Exception:
        pass
    return None


# ─────────────────────── descubrir ─────────────────────
def descubrir(od):
    """No escribe nada: muestra qué hay en Odoo para decidir el mapeo."""
    dom = [("state", "in", ESTADOS)]
    total = od.contar("sale.order", dom)
    log("sale.order en estados %s: %d pedidos" % (",".join(ESTADOS), total))

    log("   de Tienda Nube: %d" % od.contar("sale.order", dom + [("is_tn_order", "=", True)]))
    log("   de otros canales: %d" % od.contar("sale.order", dom + [("is_tn_order", "=", False)]))

    canales, tiendas = {}, {}
    muestra = None
    for p in od.todos("sale.order", dom,
                      ["name", "date_order", "is_tn_order", "tn_number", "tn_order_id",
                       "tn_order_status", "tn_store_id", "team_id", "amount_total"],
                      orden="date_order desc"):
        c = canal_de(p)
        canales[c] = canales.get(c, 0) + 1
        t = m2o_nombre(p.get("tn_store_id")) or "(sin tienda)"
        tiendas[t] = tiendas.get(t, 0) + 1
        if muestra is None:
            muestra = p
        if sum(canales.values()) >= 3000:
            break

    log("— canales (muestra de los mas recientes) —")
    for k, v in sorted(canales.items(), key=lambda x: -x[1]):
        log("   %-34s %6d" % (k, v))
    log("— tiendas —")
    for k, v in sorted(tiendas.items(), key=lambda x: -x[1])[:10]:
        log("   %-34s %6d" % (k, v))
    if muestra:
        log("— ejemplo de pedido —")
        for k in ("name", "date_order", "is_tn_order", "tn_number", "tn_order_id",
                  "tn_order_status", "tn_store_id", "amount_total"):
            log("   %-20s %s" % (k, muestra.get(k)))


# ─────────────────────── extracción ────────────────────
def sku_por_producto(od, ids):
    """default_code de cada product.product, que es el SKU."""
    mapa = {}
    ids = [int(i) for i in ids if i]
    for i in range(0, len(ids), 300):
        trozo = ids[i:i + 300]
        for p in od.buscar("product.product", [("id", "in", trozo)],
                           ["default_code", "name"], limite=len(trozo)):
            mapa[str(p["id"])] = (txt(p.get("default_code")), txt(p.get("name")))
    return mapa


def traer_ventas(cli, od):
    desde = watermark(cli, "odoo_ventas")
    if desde:
        corte = (desde - dt.timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
        log("ventas modificadas desde %s (incremental)" % corte)
    else:
        corte = (dt.datetime.utcnow() - dt.timedelta(days=DIAS_INICIAL)).strftime("%Y-%m-%d %H:%M:%S")
        log("carga inicial de %d dias (desde %s)" % (DIAS_INICIAL, corte))

    dom = [("state", "in", ESTADOS), ("write_date", ">=", corte)]
    ahora = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    pedidos, canal_de_pedido = [], {}
    campos = ["name", "date_order", "state", "team_id", "origin", "client_order_ref",
              "partner_id", "amount_untaxed", "amount_tax", "amount_total",
              "currency_id", "invoice_status", "write_date",
              "is_tn_order", "tn_number", "tn_order_id", "tn_order_status",
              "tn_store_id", "tn_shipping_cost", "tn_total_discount",
              "tn_shipping_status", "tn_date_order"]
    for p in od.todos("sale.order", dom, campos):
        pid = str(p["id"])
        equipo = m2o_nombre(p.get("team_id"))
        origen = txt(p.get("origin"))
        ref = txt(p.get("client_order_ref"))
        canal = canal_de(p)
        canal_de_pedido[pid] = canal
        pedidos.append({
            "fecha": fecha_de(p.get("tn_date_order") or p.get("date_order")),
            "pedido_id": pid,
            "numero": txt(p.get("name")),
            "estado": txt(p.get("state")),
            "canal": canal,
            "equipo": equipo,
            "origen": origen,
            "referencia_cliente": ref,
            "es_tn": bool(p.get("is_tn_order")),
            "tn_numero": txt(p.get("tn_number")),
            "tn_order_id": txt(p.get("tn_order_id")),
            "tn_estado": txt(p.get("tn_order_status")),
            "tienda": m2o_nombre(p.get("tn_store_id")),
            "tn_costo_envio": num(p.get("tn_shipping_cost")),
            "tn_descuento": num(p.get("tn_total_discount")),
            "tn_estado_envio": txt(p.get("tn_shipping_status")),
            "cliente_id": m2o_id(p.get("partner_id")),
            "cliente": m2o_nombre(p.get("partner_id")),
            "subtotal": num(p.get("amount_untaxed")),
            "impuestos": num(p.get("amount_tax")),
            "total": num(p.get("amount_total")),
            "moneda": m2o_nombre(p.get("currency_id")),
            "estado_factura": txt(p.get("invoice_status")),
            "unidades": 0.0,
            "lineas": 0,
            "fecha_pedido": ts_de(p.get("date_order")),
            "fecha_modificacion": ts_de(p.get("write_date")),
            "_sync_ts": ahora,
        })

    if not pedidos:
        log("sin pedidos nuevos")
        return 0, 0

    ids = [int(p["pedido_id"]) for p in pedidos]
    lineas, prods = [], set()
    crudas = []
    for i in range(0, len(ids), 200):
        trozo = ids[i:i + 200]
        for l in od.todos("sale.order.line", [("order_id", "in", trozo)],
                          ["order_id", "product_id", "name", "product_uom_qty",
                           "price_unit", "price_subtotal", "price_total"]):
            crudas.append(l)
            if m2o_id(l.get("product_id")):
                prods.add(m2o_id(l.get("product_id")))

    skus = sku_por_producto(od, prods)
    por_pedido = {}
    for l in crudas:
        pid = m2o_id(l.get("order_id"))
        if not pid:
            continue
        prod = m2o_id(l.get("product_id"))
        sku, nombre = skus.get(prod, (None, None))
        cant = num(l.get("product_uom_qty"))
        acc = por_pedido.setdefault(pid, [0.0, 0])
        acc[0] += cant
        acc[1] += 1
        lineas.append({
            "fecha": None,
            "pedido_id": pid,
            "linea_id": str(l["id"]),
            "canal": canal_de_pedido.get(pid),
            "producto_id": prod,
            "sku": sku,
            "producto": nombre or m2o_nombre(l.get("product_id")),
            "descripcion": txt(l.get("name")),
            "cantidad": cant,
            "precio_unitario": num(l.get("price_unit")),
            "subtotal": num(l.get("price_subtotal")),
            "total": num(l.get("price_total")),
            "estado_pedido": None,
            "_sync_ts": ahora,
        })

    fechas = {p["pedido_id"]: p["fecha"] for p in pedidos}
    estados = {p["pedido_id"]: p["estado"] for p in pedidos}
    for l in lineas:
        l["fecha"] = fechas.get(l["pedido_id"])
        l["estado_pedido"] = estados.get(l["pedido_id"])
    for p in pedidos:
        acc = por_pedido.get(p["pedido_id"], [0.0, 0])
        p["unidades"], p["lineas"] = acc[0], acc[1]

    merge(cli, "odoo_ventas", pedidos)
    merge(cli, "odoo_venta_lineas", lineas)

    resumen = {}
    for p in pedidos:
        resumen[p["canal"]] = resumen.get(p["canal"], 0) + 1
    log("por canal: %s" % ", ".join("%s=%d" % kv for kv in sorted(resumen.items(), key=lambda x: -x[1])))
    return len(pedidos), len(lineas)


def main():
    od = Odoo()
    if SOLO_DESCUBRIR:
        descubrir(od)
        log("modo descubrir: no se escribio nada en BigQuery")
        return
    cli = bigquery.Client(project=PROYECTO, location=LOCATION)
    n_p, n_l = traer_ventas(cli, od)
    log("listo: %d pedidos, %d lineas" % (n_p, n_l))


if __name__ == "__main__":
    main()
