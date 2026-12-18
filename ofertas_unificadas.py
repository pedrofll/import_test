"""Unificación de ofertas por modelo y variante entre todos los importadores.

Cada producto en WooCommerce representa un único (modelo + memoria + capacidad).
Cada importador (compras, tel_china, tradin, samsung, aliexpress) escribe solo su propio
bloque dentro del meta oculto `_ofertas_por_origen`, sin pisar las ofertas de los demás.

A partir de `_ofertas_por_origen` se recalcula automáticamente:
- `ofertas_tiendas`: lista JSON ordenada por precio (si dos importadores traen la misma
  tienda para el mismo móvil y variante, se queda siempre el precio más bajo).
- `tiendas_ofertas`: lista `|Tienda1|Tienda2|` para los filtros de tienda.
- `num_tiendas`: número de tiendas distintas en el producto.
- `sale_price` / `precio_actual`, `regular_price` / `precio_original`, `fuente`,
  `url_oferta`, `codigo_de_descuento`, `enviado_desde`, `enviado_desde_tg`, `version`:
  siempre reflejan la oferta más barata global.
- `importado_de`: lista separada por comas de los orígenes que aportan ofertas activas.
"""

import json
import os
import re
import time
import unicodedata
from nombres import clave_nombre

# 0 = Amazon compite por precio real; 1 = Amazon se relega al final y no fija el precio de tarjeta.
OCULTAR_PRECIO_AMAZON = os.environ.get("COMPRAS_OCULTAR_PRECIO_AMAZON", "0").strip() == "1"

# Prioridad de desempate cuando dos importadores traen la misma tienda al mismo precio.
_PRIORIDAD_ORIGEN = {
    "aliexpress": 1,
    "samsung": 2,
    "tradin": 3,
    "compras": 4,
    "tel_china": 5,
    "china": 6,
    "phone": 7,
}

ORIGEN_IMPORTADO_DEFAULT = {
    "compras": "https://comprasmartphone.com/ofertas",
    "tel_china": "Telegram_Chinabay",
    "tradin": "https://tradingshenzhen.com/",
    "samsung": "https://www.samsung.com/es/smartphones/all-smartphones/",
    "aliexpress": "AliExpress API",
    "china": "https://chinabay.es",
    "phone": "https://www.phonehouse.es",
}

_TIENDAS_CANON = {
    "aliexpress": "AliExpress",
    "aliexpressplaza": "AliExpress",
    "amazon": "Amazon",
    "carrefour": "Carrefour",
    "dhgate": "DHGate",
    "elcorteingles": "El Corte Inglés",
    "fnac": "Fnac",
    "gshopper": "Gshopper",
    "mediamarkt": "MediaMarkt",
    "miravia": "Miravia",
    "pcbox": "PCBox",
    "pccomponentes": "PcComponentes",
    "phonehouse": "Phone House",
    "powerplanet": "Powerplanet",
    "powerplanetonline": "Powerplanet",
    "samsung": "Samsung",
    "samsungstore": "Samsung",
    "samsungcom": "Samsung",
    "tradingshenzhen": "TradingShenzhen",
    "vivostore": "vivo Store",
    "xiaomistore": "Xiaomi Store",
}


def _sin_acentos(texto: str) -> str:
    s = unicodedata.normalize("NFD", str(texto or ""))
    return "".join(c for c in s if unicodedata.category(c) != "Mn")


def gb_num(v) -> str:
    """Normaliza memoria/capacidad a número de GB ('12 GB' -> '12', '1TB' -> '1024')."""
    m = re.search(r"(\d+(?:[.,]\d+)?)\s*(TB|GB)?", str(v or ""), re.I)
    if not m:
        return ""
    n = float(m.group(1).replace(",", "."))
    mult = 1024 if (m.group(2) or "").upper() == "TB" else 1
    return str(int(round(n * mult)))


def clave_variante(nombre: str, memoria: str, capacidad: str) -> tuple:
    """Clave canónica (modelo, ram_gb, rom_gb) compartida por todos los importadores."""
    n = str(nombre or "").strip().lower()
    n = re.sub(r"^xiaomi\s+(?=redmi\b|poco\b)", "", n)
    n = clave_nombre(n)
    n = n.replace("+", "plus")
    n = re.sub(r"[^a-z0-9]+", "", _sin_acentos(n).lower())
    return (n, gb_num(memoria), gb_num(capacidad))


def clave_tienda(tienda: str) -> str:
    t = re.sub(r"[^a-z0-9]+", "", _sin_acentos(str(tienda or "")).lower())
    if "aliexpress" in t:
        return "aliexpress"
    if t in ("samsungstore", "samsungcom"):
        return "samsung"
    if t == "powerplanetonline":
        return "powerplanet"
    return t


def nombre_tienda(tienda: str) -> str:
    raw = re.sub(r"\s+", " ", str(tienda or "")).strip()
    if not raw:
        return ""
    k = clave_tienda(raw)
    return _TIENDAS_CANON.get(k, raw)


def es_amazon(tienda: str) -> bool:
    return clave_tienda(tienda) == "amazon"


def precio_num(v) -> float:
    try:
        s = str(v or "").replace("€", "").strip()
        if "," in s and "." in s:
            if s.rfind(",") > s.rfind("."):
                s = s.replace(".", "").replace(",", ".")
            else:
                s = s.replace(",", "")
        elif "," in s:
            s = s.replace(",", ".")
        val = float(s)
        return val if val > 0 else float("inf")
    except (TypeError, ValueError):
        return float("inf")


def fmt_precio(v) -> str:
    n = precio_num(v)
    if n == float("inf"):
        return "0"
    return str(int(round(n))) if abs(n - round(n)) < 0.005 else f"{n:.2f}"


def bandera_envio(enviado_desde: str) -> str:
    e = str(enviado_desde or "").strip()
    low = _sin_acentos(e).lower()
    if "espana" in low:
        return "🇪🇸 España"
    if "europa" in low:
        return "🇪🇺 Europa"
    if "china" in low:
        return "🇨🇳 China"
    return ""


def normalizar_cupon(cupon: str) -> str:
    c = str(cupon or "").strip()
    if not c or re.fullmatch(r"OFERTA:?\s*PROMO\.?", c, re.I):
        return "OFERTA PROMO"
    return c


def es_cupon_real(cupon: str) -> bool:
    return normalizar_cupon(cupon) != "OFERTA PROMO"


def detectar_origen_desde_importado(imp_str: str) -> str:
    s = str(imp_str or "").lower()
    if "comprasmart" in s:
        return "compras"
    if "telegram_chinabay" in s:
        return "tel_china"
    if "tradingshenzhen" in s:
        return "tradin"
    if "samsung.com" in s:
        return "samsung"
    if "aliexpress api" in s:
        return "aliexpress"
    if "chinabay.es" in s:
        return "china"
    if "phonehouse" in s:
        return "phone"
    return "otro"


def normalizar_oferta(o: dict, origen: str) -> dict:
    """Devuelve una oferta normalizada con el esquema que lee omv-moviles.php."""
    tienda = nombre_tienda(o.get("tienda") or o.get("fuente") or "")
    p_act_n = precio_num(o.get("precio") if o.get("precio") is not None else o.get("p_act"))
    p_reg_n = precio_num(o.get("precio_anterior") if o.get("precio_anterior") is not None else o.get("p_reg"))
    if p_act_n == float("inf"):
        return {}
    if p_reg_n == float("inf") or p_reg_n < p_act_n:
        p_reg_n = p_act_n

    url_oferta = str(o.get("url_oferta") or o.get("url_venta") or "").strip()
    url_larga = str(o.get("url_venta_larga") or o.get("url_sin_acortar_con_mi_afiliado") or "").strip()
    if not url_oferta:
        url_oferta = url_larga
    if not tienda or not url_oferta:
        return {}

    env = str(o.get("enviado_desde") or "").strip()
    if _sin_acentos(env).lower() == "espana":
        env = "España"

    out = {
        "tienda": tienda,
        "precio": fmt_precio(p_act_n),
        "precio_anterior": fmt_precio(p_reg_n),
        "cupon": normalizar_cupon(o.get("cupon") or o.get("cup") or o.get("codigo_de_descuento") or ""),
        "url_oferta": url_oferta,
        "url_venta_larga": url_larga,
        "enlace_importado": str(o.get("enlace_importado") or o.get("url_imp") or o.get("url_importada") or "").strip(),
        "url_limpia": str(o.get("url_limpia") or o.get("url_importada_sin_afiliado") or "").strip(),
        "enviado_desde": env,
        "version": str(o.get("version") or o.get("ver") or "").strip(),
        "origen": str(o.get("origen") or origen or "").strip() or "otro",
    }
    fecha = str(o.get("fecha") or "").strip()
    if fecha:
        out["fecha"] = fecha
    return out


def _meta_dict(prod: dict) -> dict:
    return {m.get("key"): str(m.get("value", "")) for m in (prod.get("meta_data") or []) if isinstance(m, dict) and m.get("key")}


def leer_ofertas_por_origen(prod: dict) -> dict:
    """Lee el mapa {origen: [ofertas...]} de un producto WooCommerce.
    Si el producto viene del formato antiguo (sin _ofertas_por_origen), lo reconstruye
    desde ofertas_tiendas o desde los campos simples (fuente, precio_actual, url_oferta)."""
    meta = _meta_dict(prod)
    raw_map = meta.get("_ofertas_por_origen", "").strip()
    if raw_map:
        try:
            parsed = json.loads(raw_map)
            if isinstance(parsed, dict):
                limpio = {}
                for org, lst in parsed.items():
                    if not isinstance(lst, list):
                        continue
                    norm_lst = [x for x in (normalizar_oferta(it, org) for it in lst if isinstance(it, dict)) if x]
                    if norm_lst:
                        limpio[str(org)] = norm_lst
                if limpio:
                    return limpio
        except Exception:
            pass

    org = detectar_origen_desde_importado(meta.get("importado_de", ""))
    raw_list = meta.get("ofertas_tiendas", "").strip()
    if raw_list:
        try:
            parsed_l = json.loads(raw_list)
            if isinstance(parsed_l, list):
                norm_lst = [x for x in (normalizar_oferta(it, it.get("origen") or org) for it in parsed_l if isinstance(it, dict)) if x]
                if norm_lst:
                    agrup = {}
                    for it in norm_lst:
                        agrup.setdefault(it["origen"], []).append(it)
                    return agrup
        except Exception:
            pass

    # Formato clásico de una sola tienda
    tienda = meta.get("fuente", "").strip()
    precio = meta.get("precio_actual") or prod.get("sale_price") or prod.get("price") or ""
    if tienda and precio_num(precio) < float("inf"):
        una = normalizar_oferta({
            "tienda": tienda,
            "precio": precio,
            "precio_anterior": meta.get("precio_original") or prod.get("regular_price") or precio,
            "cupon": meta.get("codigo_de_descuento", ""),
            "url_oferta": meta.get("url_oferta") or meta.get("url_sin_acortar_con_mi_afiliado") or prod.get("external_url") or "",
            "url_venta_larga": meta.get("url_sin_acortar_con_mi_afiliado", ""),
            "enlace_importado": meta.get("enlace_de_compra_importado", ""),
            "url_limpia": meta.get("url_importada_sin_afiliado", ""),
            "enviado_desde": meta.get("enviado_desde", ""),
            "version": meta.get("version", ""),
            "fecha": meta.get("fecha", ""),
        }, org)
        if una:
            return {org: [una]}
    return {}


def estabilizar_enlaces(ofertas_nuevas: list, local_prod: dict) -> list:
    """Reutiliza enlaces acortados previos cuando url_venta_larga no ha cambiado."""
    prev_short = {}
    if local_prod:
        meta = _meta_dict(local_prod)
        for lst in leer_ofertas_por_origen(local_prod).values():
            for it in lst:
                larga = str(it.get("url_venta_larga") or "").strip()
                corta = str(it.get("url_oferta") or "").strip()
                if larga and corta and (corta.startswith("https://is.gd/") or corta.startswith("https://www.amazon.")):
                    prev_short[larga] = corta
        larga_m = meta.get("url_sin_acortar_con_mi_afiliado", "").strip()
        corta_m = meta.get("url_oferta", "").strip()
        if larga_m and corta_m and (corta_m.startswith("https://is.gd/") or corta_m.startswith("https://www.amazon.")):
            prev_short.setdefault(larga_m, corta_m)

    estables = []
    for it in ofertas_nuevas:
        copia = dict(it)
        larga = str(copia.get("url_venta_larga") or "").strip()
        if larga and larga in prev_short:
            copia["url_oferta"] = prev_short[larga]
        estables.append(copia)
    return estables


def combinar_ofertas(por_origen: dict, ocultar_amazon=None) -> tuple:
    """Combina las ofertas de todos los orígenes y deduplica por tienda quedándose SIEMPRE
    con el precio más bajo para cada tienda.

    Devuelve (ofertas_visibles, mejor_oferta).
    """
    if ocultar_amazon is None:
        ocultar_amazon = OCULTAR_PRECIO_AMAZON

    por_tienda = {}
    for org, lst in (por_origen or {}).items():
        if not isinstance(lst, list):
            continue
        for raw in lst:
            o = normalizar_oferta(raw, org)
            if not o:
                continue
            kt = clave_tienda(o["tienda"])
            actual = por_tienda.get(kt)
            if actual is None:
                por_tienda[kt] = o
            else:
                p_new = precio_num(o["precio"])
                p_old = precio_num(actual["precio"])
                if p_new < p_old - 0.005:
                    por_tienda[kt] = o
                elif abs(p_new - p_old) <= 0.005:
                    # A igualdad de precio, prioriza cupón real y luego fuente más directa.
                    rank_new = (0 if es_cupon_real(o["cupon"]) else 1, _PRIORIDAD_ORIGEN.get(o["origen"], 99))
                    rank_old = (0 if es_cupon_real(actual["cupon"]) else 1, _PRIORIDAD_ORIGEN.get(actual["origen"], 99))
                    if rank_new < rank_old:
                        por_tienda[kt] = o

    visibles = sorted(
        por_tienda.values(),
        key=lambda x: (
            1 if (ocultar_amazon and es_amazon(x["tienda"])) else 0,
            precio_num(x["precio"]),
            x["tienda"].lower(),
        ),
    )
    mejor = visibles[0] if visibles else None
    return visibles, mejor


def serializar_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def tiendas_pipe(ofertas_visibles: list) -> str:
    nombres = []
    for o in ofertas_visibles:
        t = str(o.get("tienda") or "").strip()
        if t and t not in nombres:
            nombres.append(t)
    return ("|" + "|".join(nombres) + "|") if nombres else ""


def construir_importado_de(por_origen: dict, origen_urls: dict = None) -> str:
    """Genera el campo importado_de con todos los orígenes activos del producto."""
    mapa = dict(ORIGEN_IMPORTADO_DEFAULT)
    if origen_urls:
        mapa.update({k: v for k, v in origen_urls.items() if v})
    partes = []
    for org in sorted(por_origen.keys(), key=lambda k: (_PRIORIDAD_ORIGEN.get(k, 99), k)):
        if not por_origen.get(org):
            continue
        val = str(mapa.get(org, org)).strip().rstrip("/") if org != "tradin" else str(mapa.get(org, org)).strip()
        if val and val not in partes:
            partes.append(val)
    return ", ".join(partes)


def construir_actualizacion_producto(local_prod: dict, nuevo_por_origen: dict, origen_urls: dict = None, ocultar_amazon=None) -> tuple:
    """Calcula el payload PUT mínimo para actualizar un producto existente tras cambiar
    las ofertas de un origen. Solo toca sale_price/precio_actual si cambia el precio mínimo global.

    Devuelve (payload_dict, lista_de_cambios). Si no hay cambios, lista_de_cambios es [].
    """
    visibles, mejor = combinar_ofertas(nuevo_por_origen, ocultar_amazon=ocultar_amazon)
    if not mejor:
        return {}, []

    meta = _meta_dict(local_prod)
    cambios = []
    payload = {"meta_data": []}

    p_act_new = mejor["precio"]
    p_reg_new = mejor["precio_anterior"]
    p_act_old = precio_num(meta.get("precio_actual") or local_prod.get("sale_price") or local_prod.get("price"))
    p_reg_old = precio_num(meta.get("precio_original") or local_prod.get("regular_price"))

    if abs(precio_num(p_act_new) - p_act_old) >= 0.01:
        cambios.append(f"precio_actual ({meta.get('precio_actual', '?')} -> {p_act_new})")
        payload["sale_price"] = str(p_act_new)
        payload["meta_data"].append({"key": "precio_actual", "value": str(p_act_new)})

    if abs(precio_num(p_reg_new) - p_reg_old) >= 0.01:
        cambios.append(f"precio_original ({meta.get('precio_original', '?')} -> {p_reg_new})")
        payload["regular_price"] = str(p_reg_new)
        payload["meta_data"].append({"key": "precio_original", "value": str(p_reg_new)})

    env_tg = bandera_envio(mejor.get("enviado_desde", ""))
    campos_mejor = {
        "fuente": mejor["tienda"],
        "version": mejor.get("version", ""),
        "codigo_de_descuento": mejor.get("cupon", "OFERTA PROMO"),
        "enviado_desde": mejor.get("enviado_desde", ""),
        "enviado_desde_tg": env_tg,
        "url_oferta": mejor.get("url_oferta", ""),
        "url_sin_acortar_con_mi_afiliado": mejor.get("url_venta_larga", ""),
        "enlace_de_compra_importado": mejor.get("enlace_importado", ""),
        "url_importada_sin_afiliado": mejor.get("url_limpia", ""),
    }
    for k, v in campos_mejor.items():
        if v and str(meta.get(k, "")) != str(v):
            cambios.append(f"{k} ({meta.get(k, '')} -> {v})" if k in ("fuente", "codigo_de_descuento") else f"{k}")
            payload["meta_data"].append({"key": k, "value": str(v)})

    ofertas_json = serializar_json(visibles)
    por_origen_limpio = {k: v for k, v in nuevo_por_origen.items() if v}
    por_origen_json = serializar_json(por_origen_limpio)
    tiendas_str = tiendas_pipe(visibles)
    imp_nuevo = construir_importado_de(por_origen_limpio, origen_urls=origen_urls)

    if ofertas_json != meta.get("ofertas_tiendas", ""):
        prev_n = len(combinar_ofertas(leer_ofertas_por_origen(local_prod), ocultar_amazon=ocultar_amazon)[0])
        new_n = len(visibles)
        cambios.append(f"ofertas_tiendas ({prev_n} -> {new_n} tiendas)" if prev_n != new_n else f"ofertas_tiendas ({new_n} tiendas)")
        payload["meta_data"].append({"key": "ofertas_tiendas", "value": ofertas_json})
        payload["meta_data"].append({"key": "tiendas_ofertas", "value": tiendas_str})
        payload["meta_data"].append({"key": "num_tiendas", "value": str(new_n)})

    if por_origen_json != meta.get("_ofertas_por_origen", ""):
        payload["meta_data"].append({"key": "_ofertas_por_origen", "value": por_origen_json})
        if not any(c.startswith("ofertas_tiendas") for c in cambios):
            cambios.append("_ofertas_por_origen")

    if imp_nuevo and imp_nuevo != meta.get("importado_de", ""):
        payload["meta_data"].append({"key": "importado_de", "value": imp_nuevo})
        cambios.append("importado_de")

    if str(meta.get("ausente_runs", "0") or "0") not in ("0", ""):
        payload["meta_data"].append({"key": "ausente_runs", "value": "0"})
        cambios.append("vuelve a aparecer")

    return payload, cambios


def meta_inicial_ofertas(origen: str, ofertas_origen: list, origen_urls: dict = None, ocultar_amazon=None) -> list:
    """Devuelve la lista de entradas meta_data para inicializar un producto nuevo."""
    por_origen = {origen: [x for x in (normalizar_oferta(o, origen) for o in ofertas_origen) if x]}
    visibles, _ = combinar_ofertas(por_origen, ocultar_amazon=ocultar_amazon)
    return [
        {"key": "ofertas_tiendas", "value": serializar_json(visibles)},
        {"key": "tiendas_ofertas", "value": tiendas_pipe(visibles)},
        {"key": "num_tiendas", "value": str(len(visibles))},
        {"key": "_ofertas_por_origen", "value": serializar_json(por_origen)},
    ]


def _score_candidato_canonico(prod: dict) -> tuple:
    meta = _meta_dict(prod)
    pub = 0 if prod.get("status") == "publish" else 1
    tiene_ot = 0 if (meta.get("ofertas_tiendas") and meta.get("ofertas_tiendas") != "[]") else 1
    return (pub, tiene_ot, int(prod.get("id") or 0))


def cargar_catalogo_wc(wcapi, intentos: int = 4):
    """Descarga todos los productos de WooCommerce (status=any) con reintentos.
    Devuelve lista de productos o None si falla alguna página."""
    items = []
    page = 1
    while True:
        data = None
        for k in range(intentos):
            try:
                r = wcapi.get("products", params={"per_page": 100, "page": page, "status": "any"})
                d = r.json()
                if r.status_code == 200 and isinstance(d, list):
                    data = d
                    break
                if isinstance(d, dict) and "invalid_page_number" in str(d.get("code", "")):
                    data = []
                    break
            except Exception:
                pass
            time.sleep(4 * (k + 1))
        if data is None:
            return None
        if not data:
            return items
        items.extend(data)
        page += 1


def indexar_catalogo_por_variante(productos_wc: list) -> dict:
    """Devuelve {clave_variante: producto_canonico} eligiendo el mejor producto si hubiera duplicados."""
    grupos = {}
    for p in productos_wc or []:
        meta = _meta_dict(p)
        kv = clave_variante(p.get("name", ""), meta.get("memoria", ""), meta.get("capacidad", ""))
        if not kv[0] or not kv[1] or not kv[2]:
            continue
        grupos.setdefault(kv, []).append(p)
    return {kv: sorted(lst, key=_score_candidato_canonico)[0] for kv, lst in grupos.items()}


def productos_con_origen(productos_wc: list, origen: str) -> list:
    """Productos WooCommerce que tienen al menos una oferta registrada para `origen`."""
    out = []
    for p in productos_wc or []:
        if origen in leer_ofertas_por_origen(p):
            out.append(p)
    return out


def fusionar_origen_en_producto(
    wcapi,
    local_prod: dict,
    origen: str,
    ofertas_origen: list,
    origen_urls: dict = None,
    extra_fields: dict = None,
    extra_meta: list = None,
    dry_run: bool = False,
) -> tuple:
    """Actualiza el bloque `origen` dentro de `local_prod` conservando los demás orígenes.
    Si el mismo nombre de tienda aparece en otro origen, gana el precio más bajo.
    Devuelve (estado, cambios): estado in ('actualizado', 'sin_cambios', 'error').
    """
    por_origen = leer_ofertas_por_origen(local_prod)
    norm_nuevas = [x for x in (normalizar_oferta(o, origen) for o in ofertas_origen) if x]
    norm_nuevas = estabilizar_enlaces(norm_nuevas, local_prod)
    por_origen[origen] = norm_nuevas

    payload, cambios = construir_actualizacion_producto(local_prod, por_origen, origen_urls=origen_urls)

    if extra_fields:
        for k, v in extra_fields.items():
            payload[k] = v
            cambios.append(k)
    if extra_meta:
        payload.setdefault("meta_data", []).extend(extra_meta)

    if not cambios:
        return "sin_cambios", []

    if dry_run:
        return "actualizado", cambios

    res = wcapi.put(f"products/{local_prod['id']}", payload)
    if getattr(res, "status_code", 200) in (200, 201):
        # Actualiza el dict local en memoria para que futuras fusiones en el mismo run vean el estado nuevo.
        _aplicar_payload_en_memoria(local_prod, payload)
        return "actualizado", cambios
    return "error", [f"HTTP {getattr(res, 'status_code', '?')}"]


def _aplicar_payload_en_memoria(local_prod: dict, payload: dict) -> None:
    if "name" in payload:
        local_prod["name"] = payload["name"]
    if "sale_price" in payload:
        local_prod["sale_price"] = payload["sale_price"]
        local_prod["price"] = payload["sale_price"]
    if "regular_price" in payload:
        local_prod["regular_price"] = payload["regular_price"]
    if "images" in payload:
        local_prod["images"] = payload["images"]
    if "status" in payload:
        local_prod["status"] = payload["status"]
    if payload.get("meta_data"):
        idx = {m["key"]: m for m in local_prod.setdefault("meta_data", []) if isinstance(m, dict) and "key" in m}
        for m in payload["meta_data"]:
            if m["key"] in idx:
                idx[m["key"]]["value"] = m["value"]
            else:
                local_prod["meta_data"].append(dict(m))


def retirar_origen_de_producto(
    wcapi,
    local_prod: dict,
    origen: str,
    origen_urls: dict = None,
    dry_run: bool = False,
) -> tuple:
    """Elimina únicamente las ofertas de `origen` en `local_prod`.
    - Si quedan ofertas de otros orígenes: actualiza el producto sin borrarlo -> ('reducido', cambios).
    - Si no queda ninguna oferta de ningún origen: mueve el producto a la papelera -> ('papelera', ['sin ofertas']).
    """
    por_origen = leer_ofertas_por_origen(local_prod)
    if origen not in por_origen:
        return "sin_cambios", []
    del por_origen[origen]
    restantes = {k: v for k, v in por_origen.items() if v}

    if restantes:
        payload, cambios = construir_actualizacion_producto(local_prod, restantes, origen_urls=origen_urls)
        if not cambios:
            return "sin_cambios", []
        if dry_run:
            return "reducido", cambios
        res = wcapi.put(f"products/{local_prod['id']}", payload)
        if getattr(res, "status_code", 200) in (200, 201):
            _aplicar_payload_en_memoria(local_prod, payload)
            return "reducido", cambios
        return "error", [f"HTTP {getattr(res, 'status_code', '?')}"]

    if dry_run:
        return "papelera", ["sin ofertas restantes"]
    res = wcapi.delete(f"products/{local_prod['id']}", params={"force": False})
    if getattr(res, "status_code", 200) in (200, 201):
        return "papelera", ["sin ofertas restantes"]
    return "error", [f"HTTP {getattr(res, 'status_code', '?')}"]
