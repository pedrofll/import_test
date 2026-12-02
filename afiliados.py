"""Afiliados propios por tienda, comunes a todos los scrapers.

Cada tienda lee su secreto AFF_<TIENDA> (variable de entorno). El valor se pega tal cual detrás de la URL limpia
(sin los parámetros de seguimiento de la web de origen). Si el valor lleva {url}, ahí se pone la URL del producto
codificada (enlaces profundos de Awin y similares).

Si no hay secreto para una tienda, el enlace queda limpio, sin afiliado de nadie.
"""
import os
import re
import urllib.parse

# clave -> (dominios, variable de entorno, quitar parámetros de la URL)
TIENDAS = {
    "miravia":         (("miravia.es",), "AFF_MIRAVIA", True),
    "carrefour":       (("carrefour.es",), "AFF_CARREFOUR", True),
    "elcorteingles":   (("elcorteingles.es",), "AFF_ELCORTEINGLES", True),
    "powerplanet":     (("powerplanetonline.com",), "AFF_POWERPLANET", True),
    "phonehouse":      (("phonehouse.es",), "AFF_PHONEHOUSE", True),
    "xiaomistore":     (("mi.com",), "AFF_XIAOMI_STORE", True),
    "amazon":          (("amazon.es", "amazon.com"), "AFF_AMAZON", True),
    "mediamarkt":      (("mediamarkt.es",), "AFF_MEDIAMARKT", True),
    "pccomponentes":   (("pccomponentes.com",), "AFF_PCCOMPONENTES", True),
    "gshopper":        (("gshopper.com",), "AFF_GSHOPPER", True),
    "dhgate":          (("dhgate.com",), "AFF_DHGATE", True),
    "tradingshenzhen": (("tradingshenzhen.com",), "AFF_TRADINGSENZHEN", True),
    "fnac":            (("fnac.es",), "AFF_FNAC", True),
    "aliexpress":      (("aliexpress.com", "aliexpress.us", "aliexpress.es"), "AFF_ALIEXPRESS", False),
}

_RE_ASIN = re.compile(r"/(?:dp|gp/product)/([A-Z0-9]{10})(?=/|$)", re.I)


def amazon_es(*urls):
    """Enlace limpio de Amazon España (https://www.amazon.es/dp/<ASIN>) a partir de cualquiera de las URLs dadas.
    Al expandir desde fuera de España, Amazon redirige a amazon.com. Primero se busca un enlace amazon.es
    (la propia URL o el 'ar_su' que guarda Amazon); si no hay, se usa el ASIN del enlace amazon.* que haya.
    Devuelve '' si no es un producto concreto (p. ej. una búsqueda)."""
    cands = []
    for u in urls:
        if not u:
            continue
        cands.append(u)
        try:
            for v in urllib.parse.parse_qs(urllib.parse.urlparse(u).query).get("ar_su", []):
                cands.append(v)
        except Exception:
            pass
    otros = []
    for u in cands:
        try:
            pu = urllib.parse.urlparse(u)
            host = pu.netloc.lower()
            m = _RE_ASIN.search(pu.path)
            if not m or "amazon." not in host:
                continue
            canon = f"https://www.amazon.es/dp/{m.group(1).upper()}"
            if host.endswith("amazon.es"):
                return canon
            otros.append(canon)
        except Exception:
            continue
    return otros[0] if otros else ""


def tienda_de_url(url):
    host = urllib.parse.urlparse((url or "").strip()).netloc.lower()
    for clave, (dominios, _, _) in TIENDAS.items():
        if any(host == d or host.endswith("." + d) for d in dominios):
            return clave
    return ""


def enlace_limpio(url, clave=None):
    """URL del producto sin parámetros de seguimiento (los de comprasmart, Chinabay, awin, utm...)."""
    u = (url or "").strip().replace("&amp;", "&")
    clave = clave or tienda_de_url(u)
    if not u or not clave:
        return u
    if clave == "aliexpress":
        m = re.search(r"/item/(\d+)", u)
        return f"https://es.aliexpress.com/item/{m.group(1)}.html" if m else u.split("?")[0]
    if TIENDAS[clave][2]:
        return u.split("#")[0].split("?")[0]
    return u


def con_mi_afiliado(url, clave=None):
    """Devuelve la URL limpia + mi afiliado (si hay secreto para esa tienda)."""
    clave = clave or tienda_de_url(url)
    base = enlace_limpio(url, clave)
    if not clave or clave in ("phonehouse", "pccomponentes", "powerplanet"):   # sin afiliación en Phone House, PcComponentes ni Powerplanet: enlace limpio
        return base
    aff = (os.environ.get(TIENDAS[clave][1], "") or "").strip()
    if not aff:
        return base
    if "{url}" in aff:
        return aff.replace("{url}", urllib.parse.quote(base, safe=""))
    if aff[0] in "/#":
        return base + aff
    if aff[0] in "?&":
        aff = aff[1:]
    return base + ("&" if "?" in base else "?") + aff
