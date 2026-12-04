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
    "nothing phone", "zte", "nubia", "tecno", "infinix", "vivo", "iqoo", "google pixel", "huawei", "ulefone",
    "doogee", "blackview", "cubot", "oukitel",
]
# Franjas de precio en euros (mín, máx)
FRANJAS = [(80, 150), (150, 220), (220, 300), (300, 420), (420, 600), (600, 900), (900, 1500), (1500, 2500)]
PAGINAS_MARCA = 3       # páginas por marca y franja
# Líneas y modelos sin franja de precio
MODELOS = [
    "xiaomi mix", "xiaomi mix flip", "xiaomi mix fold", "xiaomi fold", "xiaomi civi", "xiaomi ultra", "xiaomi pro",
    "redmi note 15", "redmi note 14", "redmi note 13", "redmi note 17", "redmi 15", "redmi 14c", "redmi 13", "redmi a5",
    "redmi turbo", "redmi k",
    "poco x", "poco f", "poco m", "poco c", "poco x8", "poco f8", "poco f9", "poco m8",
    "realme 16", "realme 15", "realme 14", "realme gt", "realme c", "realme note", "realme p", "realme narzo",
    "samsung galaxy a", "samsung galaxy s", "samsung galaxy m", "samsung galaxy z fold", "samsung galaxy z flip",
    "samsung galaxy a57", "samsung galaxy a56", "samsung galaxy a36", "samsung galaxy s25", "samsung galaxy s26",
    "honor magic", "honor 600", "honor 400", "honor x", "honor x9", "honor x7", "honor 200", "honor magic v",
    "oppo reno", "oppo find", "oppo find x", "oppo a", "oppo k", "oneplus nord", "oneplus 13", "oneplus 15", "oneplus ace",
    "motorola edge", "moto g", "moto e", "motorola razr", "motorola g",
    "nothing phone 3", "cmf phone", "nubia", "zte blade", "tecno spark", "tecno camon", "tecno pova", "infinix hot",
    "infinix note", "infinix zero", "vivo y", "vivo v", "vivo x", "iqoo", "pixel 9", "pixel 10", "huawei nova", "huawei pura",
]
# Xiaomi 12 ... 40 (y las T): los números altos devolverán poco, pero así no hay que tocar el script cuando salgan nuevos
MODELOS += [f"xiaomi {n}" for n in range(12, 41)] + [f"xiaomi {n}t" for n in range(12, 31)]
PAGINAS_MODELO = 2      # páginas por modelo
POR_PAGINA = 50
PRECIO_MIN = 80.0       # mismo suelo que compras.py para móviles
PRECIO_MAX = 2500.0
CAMPOS = ("product_id,product_title,product_main_image_url,target_sale_price,target_original_price,"
          "promotion_link,product_detail_url,discount,first_level_category_name,second_level_category_name,"
          "lastest_volume,evaluate_rate,shop_name,commission_rate,target_sale_price_currency")


def firmar(params: dict) -> str:
    base = "".join(f"{k}{params[k]}" for k in sorted(params))
    return hmac.new(APP_SECRET.encode(), base.encode(), hashlib.sha256).hexdigest().upper()


def llamar(metodo: str, extra: dict):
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
        return r.status_code, r.json()
    except Exception:
        return r.status_code, {"raw": r.text[:300]}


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

MARCAS = ("xiaomi", "redmi", "poco", "realme", "samsung", "honor", "oppo", "oneplus", "zte", "motorola", "moto",
          "nothing", "vivo", "infinix", "tecno", "google", "pixel", "tcl", "nubia", "huawei")
_RE_MARCA = re.compile(r"(?<![A-Za-z0-9])(xiaomi|redmi|poco|realme|samsung|honor|oppo|oneplus|zte|nubia|motorola|moto|"
                       r"nothing|vivo|infinix|tecno|google|tcl|huawei)(?![A-Za-z0-9])", re.I)
_PARAR = {"versión", "version", "global", "europea", "europeo", "eu", "ue", "eea", "smartphone", "teléfono", "telefono",
          "móvil", "movil", "celular", "inteligente", "con", "de", "del", "para", "original", "nuevo", "nueva", "oficial",
          "memoria", "ram", "pantalla", "batería", "bateria", "cámara", "camara", "android", "dual", "sim", "nfc", "ia",
          "estreno", "naranja", "negro", "blanco", "azul", "verde", "gris", "rosa", "plata", "dorado", "rojo", "morado",
          "violeta", "teléfonos", "telefonos", "móviles", "moviles", "mundial", "snapdragon", "mediatek", "dimensity",
          "exynos", "y", "con", "lte", "desbloqueado", "serie", "la", "el", "el", "unids", "uds"}
_RE_UNIDAD = re.compile(r"^\d+([.,]\d+)?(mah|gb|tb|mp|hz|w|\"|''|”|pulgadas|k)?$", re.I)
_RAMS = {3, 4, 6, 8, 12, 16, 18, 24}
_ROMS = {64, 128, 256, 512, 1024}


def titulo_modelo(t: str) -> str:
    """Marca + modelo (hasta 5 palabras) a partir del título largo de AliExpress."""
    m = _RE_MARCA.search(t or "")
    if not m:
        return ""
    resto = t[m.start():]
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
        if i > 0 and re.fullmatch(r"\d+(gb|tb|mah|mp|hz|w)", base):
            break
        if i > 0 and base in [x.lower() for x in out]:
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


def main():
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

    for marca in MARCAS:
        for franja in FRANJAS:
            ejecutar(marca, franja, PAGINAS_MARCA)
    for modelo in MODELOS:
        ejecutar(modelo, None, PAGINAS_MODELO)

    print(f"\n📦 Productos distintos: {len(vistos)}\n")
    descartes = {}
    buenos = {}
    for pid, p in vistos.items():
        def descarta(motivo):
            descartes.setdefault(motivo, []).append(((p.get("product_title") or "")[:70], p.get("promotion_link") or p.get("product_detail_url") or ""))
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
        nombre, ram, cap = limpiar_titulo(titulo)
        if not nombre or not _RE_MARCA.search(nombre) and not re.match(r"(?i)(redmi|poco|galaxy)", nombre):
            descarta("marca no reconocida")
            continue
        if not ram or not cap:
            descarta("sin RAM/capacidad en el título")
            continue
        if orig < precio or orig > precio * 2.5:
            orig = precio  # precio anterior incoherente: se publica sin descuento
        clave = f"{nombre}_{cap}_{ram}"
        if clave in buenos and buenos[clave]["precio"] <= precio:
            descarta("duplicado más caro")
            continue
        buenos[clave] = {"nombre": nombre, "ram": ram, "cap": cap, "precio": precio, "orig": orig,
                         "ventas": p.get("lastest_volume"), "valoracion": p.get("evaluate_rate"),
                         "tienda": p.get("shop_name"), "titulo": titulo[:90],
                         "enlace": p.get("promotion_link") or "", "url": (p.get("product_detail_url") or "").split("?")[0],
                         "imagen": p.get("product_main_image_url")}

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
        if "sin RAM" in motivo or "marca" in motivo:
            for t, enlace in lst[:80]:
                print(f"    · {t}")
                print(f"        {enlace}")


if __name__ == "__main__":
    main()
