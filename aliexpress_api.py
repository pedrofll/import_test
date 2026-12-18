"""AliExpress Afiliados (API oficial): búsqueda de móviles y enlace de afiliado propio.

FASE 1 (este fichero): solo CONSULTA y muestra lo que encontraría. No toca la web ni los canales.
Variables de entorno: ALI_APP_KEY, ALI_APP_SECRET, ALI_TRACKING_ID (por defecto 'marpe').
"""
import hashlib
import hmac
import json
import os
import re
import sys
import time

import requests

ENDPOINT = "https://api-sg.aliexpress.com/sync"
APP_KEY = os.environ.get("ALI_APP_KEY", "").strip()
APP_SECRET = os.environ.get("ALI_APP_SECRET", "").strip()
TRACKING_ID = os.environ.get("ALI_TRACKING_ID", "").strip() or "marpe"

# ESTRATEGIA DE BÚSQUEDA
# La API devuelve como mucho unas pocas páginas por palabra clave y siempre los más vendidos, así que una sola
# búsqueda "xiaomi" solo ve el principio. Para cubrir el catálogo se combinan tres cosas:
#  1) MARCAS x FRANJAS DE PRECIO: cada franja devuelve productos distintos (barato, medio, gama alta...).
#  2) LÍNEAS/MODELOS concretos (Redmi Note 15, Poco F, Galaxy A, Xiaomi 12..40...): para lo que quede fuera.
#  3) Se deduplica por product_id y se descartan accesorios (categoría), reacondicionados y marcas desconocidas.
# Categoría 509 = Teléfonos y telecomunicaciones.
MARCAS = [
    "xiaomi", "redmi", "redmi note", "poco", "realme", "samsung galaxy", "honor", "oppo", "oneplus", "motorola",
    "nothing phone", "vivo", "iqoo", "google pixel", "huawei",
]
# Franjas de precio en euros (mín, máx)
FRANJAS = [(100, 150), (150, 220), (220, 300), (300, 420), (420, 600), (600, 900), (900, 1500), (1500, 2500)]
PAGINAS_MARCA = 3       # páginas por marca y franja
# Líneas y modelos sin franja de precio. Se generan por numeración para no dejarse generaciones antiguas ni nuevas.
def _n(prefijo, desde, hasta, sufijos=("",)):
    return [f"{prefijo}{i}{x}".strip() for i in range(desde, hasta + 1) for x in sufijos]


def _p(prefijo, numeros, sufijos=("",)):
    return [f"{prefijo}{i}{x}".strip() for i in numeros for x in sufijos]


MODELOS = []
# --- Xiaomi / Redmi / Poco ---
MODELOS += _n("xiaomi ", 12, 23) + ["xiaomi mix", "xiaomi mix flip", "xiaomi mix fold", "xiaomi fold", "xiaomi civi",
                                                "xiaomi civi 4", "xiaomi civi 5", "xiaomi ultra", "xiaomi pro"]
MODELOS += _n("redmi note ", 10, 22, ("", " pro", " pro+"))
MODELOS += _n("redmi ", 12, 20) + _n("redmi a", 1, 8) + _p("redmi k", (60, 70, 80, 90, 100)) + _n("redmi turbo ", 3, 11)
MODELOS += _n("poco x", 4, 13) + _n("poco f", 5, 14) \
           + _n("poco m", 5, 13) + _p("poco c", (40, 50, 51, 61, 65, 71, 75, 85)) + ["pocophone", "poco"]
# --- Realme ---
MODELOS += _n("realme ", 11, 22) + _n("realme gt ", 5, 13) \
           + ["realme gt neo", "realme gt neo 6", "realme gt neo 7", "realme gt 7t", "realme gt 8 pro"] \
           + _p("realme c", (51, 53, 55, 61, 63, 65, 67, 71, 75, 85, 100, 105)) + _n("realme p", 1, 10) \
           + ["realme narzo 50", "realme narzo 60", "realme narzo 70", "realme narzo 80", "realme narzo 90", "realme narzo 100", "realme note 50",
              "realme note 60", "realme note 70", "realme narzo", "realme note", "realme neo", "realme v", "realme x"]
# --- OnePlus ---
MODELOS += _n("oneplus ", 11, 20) + _n("oneplus nord ", 3, 11) \
           + ["oneplus nord n30", "oneplus nord n20", "oneplus open", "oneplus ace", "oneplus ace 3", "oneplus ace 5", "oneplus pad",
              "oneplus nord ce 4", "oneplus nord ce 5", "oneplus nord", "oneplus"]
# --- Oppo ---
MODELOS += _n("oppo reno", 8, 21) + _n("oppo find x", 6, 14) \
           + _p("oppo a", (5, 6, 7, 8, 9, 38, 40, 53, 57, 58, 60, 74, 78, 79, 80, 94, 96, 98, 100)) + _n("oppo k", 10, 18) \
           + ["oppo find n", "oppo find n3", "oppo find n5", "oppo find n6", "oppo find n7", "oppo find n8", "oppo find", "oppo reno", "oppo a"]
# --- Honor ---
MODELOS += _n("honor magic", 5, 13) + _n("honor magic v", 2, 11) \
           + ["honor 50", "honor 70", "honor 80", "honor 90", "honor 200", "honor 300", "honor 400", "honor 500", "honor 600",
              "honor 600 pro", "honor 600 lite", "honor 700", "honor 700 pro", "honor 700 lite", "honor 400 pro", "honor 400 lite", "honor 200 pro", "honor 200 lite", "honor 90 lite"] \
           + _n("honor x", 5, 15) + ["honor play", "honor magic", "honor"]
# --- Samsung ---
MODELOS += _p("samsung galaxy a", ("05", "06", "07", "15", "16", "17", "25", "26", "35", "36", "37", "55", "56", "57", "58", "66", "67", "71", "73")) \
           + _n("samsung galaxy s", 23, 31) \
           + _p("samsung galaxy m", (15, 16, 17, 35, 36, 55, 56)) + _n("samsung galaxy z fold", 5, 13) + _n("samsung galaxy z flip", 5, 13) \
           + ["samsung galaxy note", "samsung galaxy xcover", "samsung galaxy f", "samsung galaxy a", "samsung galaxy s", "samsung galaxy m", "samsung galaxy"]
# --- Motorola ---
MODELOS += _n("motorola edge ", 40, 75) \
           + _p("moto g", (5, 15, 35, 55, 75, 85, 86, 96, 100, 105, 106)) \
           + ["motorola edge 40", "motorola edge 50", "motorola edge 60", "motorola edge 70", "moto e", "moto e14", "moto e15",
              "motorola razr", "motorola razr 40", "motorola razr 50", "motorola razr 60", "motorola razr 70", "motorola razr 80", "motorola thinkphone", "motorola moto g", "motorola edge", "motorola"]
# --- Nothing ---
MODELOS += [x for x in ["nothing phone 1", "nothing phone 2", "nothing phone 2a", "nothing phone 3", "nothing phone 3a", "nothing phone 4a", "nothing phone 4", "nothing phone 5", "nothing phone 6", "nothing phone 5a", "nothing phone 6a"]]
# --- Vivo / iQOO ---
MODELOS += ["vivo y28", "vivo y36", "vivo y400", "vivo v40", "vivo v50", "vivo v60", "vivo v70", "vivo v80", "vivo x100", "vivo x200", "vivo x300", "vivo x400", "vivo x500",
            "vivo y", "vivo v", "vivo x", "vivo x fold", "vivo t", "iqoo neo", "iqoo z", "iqoo 13", "iqoo 15", "iqoo 16", "iqoo 17", "iqoo 18", "iqoo 20", "iqoo"]
# --- Google / Huawei / otras ---
MODELOS += _n("pixel ", 8, 15) + _n("huawei nova ", 11, 20) + _n("huawei mate ", 60, 80)[::10] \
           + ["huawei pura 70", "huawei p60", "huawei pocket", "huawei"]
# sin duplicados y manteniendo el orden
MODELOS = list(dict.fromkeys(MODELOS))
PAGINAS_MODELO = 1      # páginas por modelo (50 resultados; un modelo concreto no necesita más)
POR_PAGINA = 50
PRECIO_MIN = 100.0      # precio mínimo de importación
PRECIO_MAX = 2500.0
RATIO_CARO = 1.35       # una oferta por encima de 1,35x la mediana del mismo móvil se descarta
RATIO_BARATO = 0.65     # y por debajo de 0,65x también (suele ser un anuncio engañoso o de otra variante)
# Productos descartados a mano (id de AliExpress) porque su precio no cuadra con la ficha
EXCLUIDOS_IDS = {"1005012101289367"}   # Honor 600 Lite: API 386 € vs ficha 462 €
VENTAS_MIN = 0          # ventas recientes mínimas (campo lastest_volume de la API)
CAMPOS = ("product_id,product_title,product_main_image_url,target_sale_price,target_original_price,"
          "promotion_link,product_detail_url,discount,first_level_category_name,second_level_category_name,"
          "lastest_volume,evaluate_rate,shop_name,commission_rate,target_sale_price_currency")


def firmar(params: dict) -> str:
    base = "".join(f"{k}{params[k]}" for k in sorted(params))
    return hmac.new(APP_SECRET.encode(), base.encode(), hashlib.sha256).hexdigest().upper()


def llamar(metodo: str, extra: dict, _reintentos: int = 3):
    params = {
        "app_key": APP_KEY,
        "timestamp": str(int(time.time() * 1000)),
        "sign_method": "sha256",
        "method": metodo,
        **{k: str(v) for k, v in extra.items()},
    }
    params["sign"] = firmar(params)
    r = requests.post(ENDPOINT, data=params, timeout=40)
    try:
        js = r.json()
    except Exception:
        return r.status_code, {"raw": r.text[:300]}
    # Límite de frecuencia: esperar y repetir
    if _reintentos > 0 and (js.get("error_response") or {}).get("code") == "ApiCallLimit":
        time.sleep(2.5)
        return llamar(metodo, extra, _reintentos - 1)
    return r.status_code, js


def buscar(palabra: str, pagina: int = 1, franja=None):
    extra = {}
    if franja:  # la API espera el precio en céntimos
        extra = {"min_sale_price": int(franja[0] * 100), "max_sale_price": int(franja[1] * 100)}
    st, js = llamar("aliexpress.affiliate.product.query", {
        **extra,
        "keywords": palabra,
        "category_ids": "509",
        "page_no": pagina,
        "page_size": POR_PAGINA,
        "sort": "LAST_VOLUME_DESC",
        "target_currency": "EUR",
        "target_language": "ES",
        "ship_to_country": "ES",
        "tracking_id": TRACKING_ID,
        "platform_product_type": "ALL",
        "fields": CAMPOS,
    })
    resp = js.get("aliexpress_affiliate_product_query_response")
    if not resp:
        print(f"⚠️ '{palabra}': HTTP {st}, respuesta inesperada: {json.dumps(js, ensure_ascii=False)[:400]}")
        return []
    res = resp.get("resp_result") or {}
    if str(res.get("resp_code")) != "200":
        print(f"⚠️ '{palabra}': resp_code={res.get('resp_code')} msg={res.get('resp_msg')}")
        return []
    prods = ((res.get("result") or {}).get("products") or {}).get("product") or []
    return prods


from nombres import quitar_5g

_RE_MARCA = re.compile(r"(?<![A-Za-z0-9])(xiaomi|redmi|poco|realme|samsung|galaxy|honor|oppo|oneplus|motorola|moto|"
                       r"nothing|vivo|iqoo|google|pixel|huawei|nubia|zte)(?![A-Za-z0-9])", re.I)
_PARAR = {"versión", "version", "global", "europea", "europeo", "eu", "ue", "eea", "smartphone", "teléfono", "telefono",
          "móvil", "movil", "celular", "inteligente", "con", "de", "del", "para", "original", "nuevo", "nueva", "oficial",
          "memoria", "ram", "pantalla", "batería", "bateria", "cámara", "camara", "android", "dual", "sim", "nfc", "ia",
          "estreno", "naranja", "negro", "blanco", "azul", "verde", "gris", "rosa", "plata", "dorado", "rojo", "morado",
          "violeta", "teléfonos", "telefonos", "móviles", "moviles", "mundial", "snapdragon", "mediatek", "dimensity",
          "exynos", "qualcomm", "dragon", "y", "con", "lte", "desbloqueado", "serie", "la", "el", "unids", "uds"}
_RE_UNIDAD = re.compile(r"^\d+([.,]\d+)?(mah|gb|tb|mp|hz|w|\"|''|”|pulgadas|k)?$", re.I)
_RAMS = {3, 4, 6, 8, 12, 16, 18, 24}
_ROMS = {64, 128, 256, 512, 1024}


def titulo_modelo(t: str) -> str:
    """Marca + modelo (hasta 5 palabras) a partir del título largo de AliExpress."""
    m = _RE_MARCA.search(t or "")
    if not m:
        return ""
    resto = t[m.start():]
    # "Realme-smartphone GT7 Pro" -> "Realme GT7 Pro"
    resto = re.sub(r"^([A-Za-z]+)-(?:smartphone|phone|movil|móvil)\b", r"\1", resto, flags=re.I)
    # "4G,Versión" -> "4G, Versión" y "16Pro" -> "16 Pro"
    resto = re.sub(r",(?=\S)", ", ", resto)
    resto = re.sub(r"(?<=\d)(Pro|Ultra|Max|Lite|Plus)\b", r" \1", resto, flags=re.I)
    # se corta en la primera cifra de memoria: "12 GB 512", "4+256 GB", "8GB"
    resto = re.split(r"(?<![A-Za-z0-9])\d{1,4}\s*(?:\+\s*\d{1,4}\s*)?(?:GB|TB)\b", resto, maxsplit=1, flags=re.I)[0]
    toks = re.split(r"\s+", resto.strip())
    out = []
    for i, tk in enumerate(toks):
        limpio = tk.strip(",;:|()[]")
        if i > 0 and (not limpio or tk.endswith(("," , ";", ":")) and out and False):
            break
        base = limpio.lower()
        if i > 0 and (base in _PARAR or not re.fullmatch(r"[A-Za-z0-9+]+", limpio)):
            break
        if i > 0 and _RE_UNIDAD.match(limpio) and not re.fullmatch(r"\d{1,3}[A-Za-z]?", limpio):
            break
        if i > 0 and re.search(r"\d(gb|tb|mah|mp|hz)", base):
            break
        if i > 0 and base in [x.lower() for x in out]:
            break
        # códigos de modelo de Samsung (S938B, A556B...) no forman parte del nombre comercial
        if i >= 2 and re.fullmatch(r"[A-Z]\d{3}[A-Z]{1,2}", limpio):
            break
        out.append(limpio)
        if len(out) >= 6 or tk.endswith(","):
            break
    return " ".join(out)


_ESPECIAL = {"oneplus": "OnePlus", "nubia": "Nubia", "zte": "ZTE", "gt": "GT"}


def _titulo_caso(nombre: str) -> str:
    pal = []
    for w in nombre.split():
        lw = w.lower()
        if lw in _ESPECIAL:
            pal.append(_ESPECIAL[lw])
        elif re.fullmatch(r"[A-Za-z]{1,2}", w):
            pal.append(w.upper())
        elif re.search(r"\d", w) and re.search(r"[A-Za-z]", w):
            letras = re.match(r"[A-Za-z]*", w).group(0)
            if 0 < len(letras) <= 2 or not letras:
                pal.append("".join(c.upper() if c.isalpha() else c for c in w))
            else:
                pal.append(w[:1].upper() + w[1:].lower())
        else:
            pal.append(w[:1].upper() + w[1:].lower())
    return " ".join(pal)


def memoria_capacidad(t: str):
    """(RAM, ROM) en GB como enteros, o (None, None). Solo tamaños típicos; con varias variantes toma la primera pareja."""
    t = re.sub(r"\s+", " ", t or "")
    t = re.sub(r"(\d{2,4})\s*/\s*(\d{2,4})\s*GB", r"\1GB/\2GB", t, flags=re.I)
    t = re.sub(r"(\d{2,4})\s*/\s*(\d{2,4})\s*GB", r"\1GB/\2GB", t, flags=re.I)
    for m in re.finditer(r"(?<!\d)(\d{1,2})\s*GB?\s*RAM\s*[+/ ,]?\s*(\d{2,4})\s*(GB?|TB)\b", t, flags=re.I):
        ram, rom = int(m.group(1)), int(m.group(2)) * (1024 if m.group(3).upper() == "TB" else 1)
        if ram in _RAMS and rom in _ROMS:
            return ram, rom
    for m in re.finditer(r"(?<!\d)(\d{1,2})\s*(?:GB)?(?:\s*RAM)?\s*[+/ ,]\s*(\d{2,4})\s*(GB|TB)", t, flags=re.I):
        ram, rom = int(m.group(1)), int(m.group(2)) * (1024 if m.group(3).upper() == "TB" else 1)
        if ram in _RAMS and rom in _ROMS:
            return ram, rom
    for m in re.finditer(r"(\d{2,4})\s*GB\s*\+\s*(\d{1,2})\s*GB", t, flags=re.I):
        rom, ram = int(m.group(1)), int(m.group(2))
        if ram in _RAMS and rom in _ROMS:
            return ram, rom
    ram = next((int(x) for x in re.findall(r"(?<!\d)(\d{1,2})\s*GB\s*(?:RAM|de RAM|\+)", t, flags=re.I) if int(x) in _RAMS), None)
    if ram is None:
        ram = next((int(x) for x in re.findall(r"RAM[^\d]{0,12}(\d{1,2})\s*GB", t, flags=re.I) if int(x) in _RAMS), None)
    rom = next((int(x) for x in re.findall(r"(?<!\d)(64|128|256|512|1024)\s*GB", t, flags=re.I)), None)
    return (ram, rom) if ram and rom else (None, None)


def limpiar_titulo(t: str):
    """Devuelve (nombre, ram, capacidad) con el nombre ya normalizado (sin 5G, sin Xiaomi delante de Redmi/Poco)."""
    ram, rom = memoria_capacidad(t)
    nombre = quitar_5g(_titulo_caso(titulo_modelo(t)))
    nombre = re.sub(r"^ZTE\s+(?=Nubia\b)", "", nombre, flags=re.I)
    nombre = re.sub(r"\bPro Plus\b", "Pro+", nombre, flags=re.I)   # una sola forma: "Pro+"
    nombre = re.sub(r"\bGT(\d)", r"GT \1", nombre)                 # "GT7 Pro" -> "GT 7 Pro"
    if nombre and re.search(r"\b4G\b", t or "", re.I) and not re.search(r"\b5G\b", t or "", re.I) and not re.search(r"\b4G\b", nombre, re.I):
        nombre = f"{nombre} 4G"
    return nombre, ram, rom


def sonda_detalle(vistos):
    """Prueba (solo diagnóstico): ¿qué devuelven el detalle y las variantes (SKU) de un producto sin RAM en el título?"""
    import json
    cand = []
    for pid, p in vistos.items():
        if (p.get("second_level_category_name") or "") == "Teléfonos móviles":
            if not all(limpiar_titulo(p.get("product_title") or "")[1:]):
                cand.append(pid)
        if len(cand) >= 3:
            break
    print("\n" + "=" * 70)
    print(f"🧪 SONDA de detalle/variantes con {len(cand)} productos sin RAM en el título")
    for pid in cand:
        for metodo, extra in (
            ("aliexpress.affiliate.productdetail.get", {"product_ids": pid, "tracking_id": TRACKING_ID,
                "target_currency": "EUR", "target_language": "ES", "country": "ES"}),
            ("aliexpress.affiliate.product.sku.detail.get", {"product_id": pid, "ship_to_country": "ES",
                "target_currency": "EUR", "target_language": "ES", "tracking_id": TRACKING_ID}),
        ):
            st, js = llamar(metodo, extra)
            print(f"\n▶ {metodo} producto {pid} -> HTTP {st}")
            try:
                prod = js["aliexpress_affiliate_productdetail_get_response"]["resp_result"]["result"]["products"]["product"][0]
                print("   campos devueltos:", sorted(prod.keys()))
                print("   título:", prod.get("product_title"))
            except Exception:
                print(json.dumps(js, ensure_ascii=False)[:400])
            time.sleep(1.5)


def generar_enlaces(urls):
    """Enlaces de afiliado cortos (https://s.click.aliexpress.com/e/_xxxx) para una lista de fichas, con mi tracking_id.
    Devuelve {url_ficha: enlace}. Si la API falla devuelve lo que haya (puede estar vacío)."""
    res = {}
    urls = [u for u in urls if u]
    for i in range(0, len(urls), 40):
        lote = urls[i:i + 40]
        st, js = llamar("aliexpress.affiliate.link.generate", {
            "app_signature": "ofertasdemoviles",
            "promotion_link_type": "0",
            "source_values": ",".join(lote),
            "tracking_id": TRACKING_ID,
        })
        try:
            r = js["aliexpress_affiliate_link_generate_response"]["resp_result"]
            if str(r.get("resp_code")) != "200":
                print(f"⚠️ link.generate: resp_code={r.get('resp_code')} msg={r.get('resp_msg')}", flush=True)
                continue
            for it in (r["result"]["promotion_links"]["promotion_link"] or []):
                if it.get("promotion_link") and it.get("source_value"):
                    res[it["source_value"]] = it["promotion_link"]
        except Exception:
            print(f"⚠️ link.generate: respuesta inesperada: {str(js)[:300]}", flush=True)
        time.sleep(0.5)
    return res


def _ficha(p):
    """Enlace directo a la ficha del producto (sin afiliado), a partir del id."""
    pid = str(p.get("product_id") or "").strip()
    return f"https://es.aliexpress.com/item/{pid}.html" if pid else ""


def obtener_productos():
    """Busca, filtra y deduplica. Devuelve (buenos, descartes)."""
    if not APP_KEY or not APP_SECRET:
        print("❌ Faltan ALI_APP_KEY / ALI_APP_SECRET")
        sys.exit(1)
    vistos = {}

    def ejecutar(palabra, franja, paginas):
        total = nuevos = 0
        precios = []
        for pag in range(1, paginas + 1):
            prods = buscar(palabra, pag, franja)
            total += len(prods)
            for p in prods:
                try:
                    precios.append(float(p.get("target_sale_price") or 0))
                except ValueError:
                    pass
                if str(p.get("product_id")) not in vistos:
                    nuevos += 1
                    vistos[str(p.get("product_id"))] = p
            time.sleep(0.3)
            if len(prods) < POR_PAGINA:
                break
        etiqueta = f"'{palabra}'" + (f" {franja[0]}-{franja[1]}€" if franja else "")
        rango = f" | precios vistos {min(precios):.0f}-{max(precios):.0f}€" if precios else ""
        print(f"🔎 {etiqueta}: {total} resultados, {nuevos} nuevos{rango}", flush=True)

    # En paralelo (8 hilos ≈ 10 llamadas/s, muy por debajo del límite de 1000/min) para no tardar media hora
    from concurrent.futures import ThreadPoolExecutor
    trabajos = [(m, f, PAGINAS_MARCA) for m in MARCAS for f in FRANJAS] + [(m, None, PAGINAS_MODELO) for m in MODELOS]
    print(f"▶ {len(trabajos)} búsquedas", flush=True)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda t: ejecutar(*t), trabajos))

    print(f"\n📦 Productos distintos: {len(vistos)}\n")
    return filtrar(vistos)


def filtrar(vistos):
    """Filtra y deduplica productos (de la API o de un Excel del portal). Devuelve (buenos, descartes)."""
    descartes = {}
    buenos = {}
    cands = []
    for pid, p in vistos.items():
        def descarta(motivo):
            descartes.setdefault(motivo, []).append(((p.get("product_title") or "")[:70], _ficha(p), p.get("promotion_link") or ""))
        if (p.get("second_level_category_name") or "") != "Teléfonos móviles":
            descarta("no es 'Teléfonos móviles' (piezas/accesorios)")
            continue
        titulo = p.get("product_title") or ""
        if re.search(r"reacondicionad|renewed|refurbish|usado|segunda mano", titulo, flags=re.I):
            descarta("reacondicionado/usado")
            continue
        try:
            precio = float(p.get("target_sale_price") or 0)
            orig = float(p.get("target_original_price") or 0)
        except ValueError:
            descarta("precio ilegible")
            continue
        if not (PRECIO_MIN <= precio <= PRECIO_MAX):
            descarta(f"precio fuera de rango")
            continue
        try:
            ventas = int(p.get("lastest_volume") or 0)
        except ValueError:
            ventas = 0
        if ventas < VENTAS_MIN:
            descarta(f"menos de {VENTAS_MIN} ventas")
            continue
        if str(p.get("product_id")) in EXCLUIDOS_IDS:
            descarta("excluido a mano (precio no cuadra con la ficha)")
            continue
        nombre, ram, cap = limpiar_titulo(titulo)
        if not nombre or not _RE_MARCA.search(nombre) and not re.match(r"(?i)(redmi|poco|galaxy|nubia)", nombre):
            descarta("marca no reconocida")
            continue
        if len(nombre.split()) < 2:
            descarta("marca sin modelo")
            continue
        if not ram or not cap:
            descarta("sin RAM/capacidad en el título")
            continue
        if orig < precio or orig > precio * 1.35:   # un móvil rara vez baja más de un 26%: si no, el "antes" está inflado
            orig = precio  # precio anterior incoherente: se publica sin descuento
        cands.append({"nombre": nombre, "ram": ram, "cap": cap, "precio": precio, "orig": orig,
                      "ventas": p.get("lastest_volume"), "valoracion": p.get("evaluate_rate"),
                      "tienda": p.get("shop_name"), "titulo": titulo[:90],
                      "enlace": p.get("promotion_link") or "", "url": _ficha(p),
                      "imagen": p.get("product_main_image_url"), "id": str(p.get("product_id"))})

    # --- Precios sensatos: cada oferta se compara con la mediana del mismo móvil (nombre + RAM + capacidad) ---
    from statistics import median
    grupos = {}
    for c in cands:
        grupos.setdefault((c["nombre"], c["ram"], c["cap"]), []).append(c)
    for (nombre, ram, cap), lst in grupos.items():
        ref = median([c["precio"] for c in lst]) if len(lst) >= 3 else None
        for c in sorted(lst, key=lambda x: x["precio"]):
            if ref and c["precio"] > ref * RATIO_CARO:
                descartes.setdefault("precio disparatado (muy por encima del resto)", []).append((c["titulo"], c["url"], f"{c['precio']:.0f}€ vs mediana {ref:.0f}€"))
                continue
            if ref and c["precio"] < ref * RATIO_BARATO:
                descartes.setdefault("precio sospechosamente bajo", []).append((c["titulo"], c["url"], f"{c['precio']:.0f}€ vs mediana {ref:.0f}€"))
                continue
            clave = f"{nombre}_{cap}_{ram}"
            if clave in buenos:
                descartes.setdefault("duplicado más caro", []).append((c["titulo"], c["url"], ""))
                continue
            c["mediana"] = ref
            c["n_ofertas"] = len(lst)
            buenos[clave] = c
    return buenos, descartes


def filtrar_sin_ram(vistos):
    """Extrae los anuncios válidos de móviles que NO indican RAM/capacidad en el título.
    Se usan únicamente para fusionar con la variante base de modelos que ya existen en la web
    (nunca para crear productos nuevos). Devuelve {nombre_clave: mejor_oferta}."""
    from statistics import median
    cands = []
    for pid, p in vistos.items():
        if (p.get("second_level_category_name") or "") != "Teléfonos móviles":
            continue
        titulo = p.get("product_title") or ""
        if re.search(r"reacondicionad|renewed|refurbish|usado|segunda mano", titulo, flags=re.I):
            continue
        try:
            precio = float(p.get("target_sale_price") or 0)
            orig = float(p.get("target_original_price") or 0)
        except ValueError:
            continue
        if not (PRECIO_MIN <= precio <= PRECIO_MAX):
            continue
        try:
            ventas = int(p.get("lastest_volume") or 0)
        except ValueError:
            ventas = 0
        if ventas < VENTAS_MIN or str(p.get("product_id")) in EXCLUIDOS_IDS:
            continue
        nombre, ram, cap = limpiar_titulo(titulo)
        if ram and cap:
            continue
        if not nombre or (not _RE_MARCA.search(nombre) and not re.match(r"(?i)(redmi|poco|galaxy|nubia)", nombre)):
            continue
        if len(nombre.split()) < 2:
            continue
        if orig < precio or orig > precio * 1.35:
            orig = precio
        cands.append({
            "nombre": nombre, "ram": 0, "cap": 0, "precio": precio, "orig": orig,
            "ventas": p.get("lastest_volume"), "valoracion": p.get("evaluate_rate"),
            "tienda": p.get("shop_name"), "titulo": titulo[:90],
            "enlace": p.get("promotion_link") or "", "url": _ficha(p),
            "imagen": p.get("product_main_image_url"), "id": str(p.get("product_id")),
        })

    grupos = {}
    for c in cands:
        clave = re.sub(r"[^a-z0-9]+", "", c["nombre"].lower().replace("+", "plus"))
        grupos.setdefault(clave, []).append(c)

    mejores = {}
    for clave, lst in grupos.items():
        ref = median([c["precio"] for c in lst]) if len(lst) >= 3 else None
        for c in sorted(lst, key=lambda x: x["precio"]):
            if ref and (c["precio"] > ref * RATIO_CARO or c["precio"] < ref * RATIO_BARATO):
                continue
            mejores[clave] = c
            break
    return mejores


def main():
    buenos, descartes = obtener_productos()
    print("=" * 70)
    print(f"✅ LISTOS PARA IMPORTAR: {len(buenos)}")
    for k, v in sorted(buenos.items()):
        dto = round((1 - v["precio"] / v["orig"]) * 100) if v["orig"] > v["precio"] else 0
        print(f"- {v['nombre']} | {v['ram']}GB/{v['cap']}GB | {v['precio']:.0f} € (antes {v['orig']:.0f} €, -{dto}%) | ventas {v['ventas']} | {v['tienda']}")
        print(f"    título: {v['titulo']}")
        print(f"    enlace afiliado: {v['enlace']}")
        print(f"    ficha: {v['url']}")
        print(f"    imagen: {v['imagen']}")
    print("=" * 70)
    print("❌ DESCARTADOS:")
    for motivo, lst in sorted(descartes.items(), key=lambda x: -len(x[1])):
        print(f"- {motivo}: {len(lst)}")
        if "sin RAM" in motivo or "marca" in motivo or motivo.startswith("precio "):
            for t, ficha, enlace in lst[:120]:
                print(f"    · {t}")
                print(f"        ficha: {ficha}")
                print(f"        {'dato' if motivo.startswith('precio ') else 'afiliado'}: {enlace}")


if __name__ == "__main__":
    main()
