import os
import afiliados
import re
import sys
import asyncio
import requests
import urllib.parse
import time
import math
import hashlib
import unicodedata
from imagenes_carpeta import url_imagen_carpeta
from nombres import quitar_5g, clave_nombre, nombre_original, es_excluido
from aliexpress_precio import precio_previo_aliexpress
from bs4 import BeautifulSoup
from datetime import datetime
from woocommerce import API

SCRIPT_VERSION = "2026-04-12 hotfix-isgd-external-v5"

# AliExpress ya lo trae el importador del portal (precios verificados con la ficha): aquí se salta.
FUENTES_EXCLUIDAS = {x.strip().lower() for x in os.environ.get("EXCLUIR_FUENTES", "aliexpress").split(",") if x.strip()}

# --- CONFIGURACIÓN ---
wcapi = API(
    url=os.environ["WP_URL"],
    consumer_key=os.environ["WP_KEY"],
    consumer_secret=os.environ["WP_SECRET"],
    version="wc/v3",
    timeout=60
)

# --- AFILIADOS (poner el query completo en variables de entorno) ---
# Ejemplos:
#   AFF_ALIEXPRESS="dp=XXXX&aff_fcid=...&aff_fsk=...&aff_platform=...&sk=...&aff_trace_key=..."
#   AFF_AMAZON="tag=tu-tag-21"
AFF_ALIEXPRESS = os.getenv("AFF_ALIEXPRESS", "").strip()
AFF_AMAZON = os.getenv("AFF_AMAZON", "").strip()
AFF_FNAC = os.getenv("AFF_FNAC", "").strip()
AFF_MEDIAMARKT = os.getenv("AFF_MEDIAMARKT", "").strip()
AFF_POWERPLANET = ""  # Powerplanet no tiene afiliación: enlace limpio, se ignore o no el secreto
AFF_GSHOPPER = os.getenv("AFF_GSHOPPER", "").strip()
AFF_TRADINGSENZHEN = os.getenv("AFF_TRADINGSENZHEN", "").strip()
# ✅ NUEVO: DHGate
AFF_DHGATE = os.getenv("AFF_DHGATE", "").strip()

summary_creados = []
summary_eliminados = []
summary_ignorados = []
summary_sin_foto = []  # productos que se quedan sin foto (en borrador)
summary_actualizados = []  # lista de dicts: {nombre,id,cambios}
hoy_dt = datetime.now()
hoy_fmt = hoy_dt.strftime("%d/%m/%Y %H:%M")


# ============================================================
#   LOGS A FICHERO (print -> consola + /wp-content/importador-log.txt)
# ============================================================
LOG_PATH = os.environ.get("IMPORTADOR_LOG_PATH", "/wp-content/importador-log.txt")

try:
    with open(LOG_PATH, "a", encoding="utf-8") as _f:
        _f.write("")
except Exception:
    LOG_PATH = "importador-log.txt"


def _append_log(s: str) -> None:
    try:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(s)
    except Exception:
        pass


def _url_fingerprint(u: str) -> str:
    """Devuelve una huella corta para identificar la fuente sin revelar la URL."""
    try:
        s = (u or "").strip()
        if not s:
            return ""
        return hashlib.sha256(s.encode("utf-8", errors="ignore")).hexdigest()[:10]
    except Exception:
        return ""


def _safe_filename_from_url(u: str) -> str:
    """Devuelve solo el nombre de fichero (último segmento) sin dominio ni query."""
    try:
        if not u:
            return ""
        p = urllib.parse.urlparse(u)
        path = (p.path or "").strip("/")
        return path.split("/")[-1] if path else ""
    except Exception:
        return ""


def print(*args, sep=" ", end="\n", file=None, flush=False):
    # consola
    import builtins as _b
    _b.print(*args, sep=sep, end=end, file=file, flush=flush)

    # fichero (solo si no redirigen a otro 'file')
    try:
        if file is None or file in (sys.stdout, sys.stderr):
            msg = sep.join(str(a) for a in args)
            _append_log(msg + (end if end else ""))
    except Exception:
        pass


def log_bloque_inicio():
    print("\n" + "=" * 80)
    print(f"RUN: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"SCRIPT_VERSION: {SCRIPT_VERSION}")
    print("=" * 80)


def acortar_url(url_larga: str) -> str:
    if str(url_larga).lower().startswith(("https://www.amazon.", "https://amazon.", "http://www.amazon.", "http://amazon.")):
        return url_larga     # Amazon no admite acortadores de terceros: enlace directo con el tag
    """Acorta con is.gd, pero solo acepta respuestas que sean URL válidas.
    Si is.gd falla y devuelve textos como 'Error: database query failed', conserva la URL larga.
    """
    if not url_larga:
        return ""
    try:
        url_encoded = urllib.parse.quote(url_larga, safe="")
        r = requests.get(f"https://is.gd/create.php?format=simple&url={url_encoded}", timeout=15, headers={"User-Agent": "Mozilla/5.0"})
        txt = (r.text or "").strip()
        if r.status_code != 200:
            return url_larga
        if not txt:
            return url_larga
        low = txt.lower()
        if low.startswith("error:") or "database query failed" in low or "please try again" in low:
            return url_larga
        if txt.startswith("http://") or txt.startswith("https://"):
            return txt
        return url_larga
    except Exception:
        return url_larga


def _contiene_ellipsis(u: str) -> bool:
    return ("..." in (u or "")) or ("…" in (u or ""))


def normalizar_url_aliexpress(url: str) -> str:
    """Reconstruye canonical de AliExpress para evitar URLs truncadas o con query basura."""
    if not url:
        return ""
    u = str(url).strip().replace("&amp;", "&").replace("…", "...")
    # extraer item id
    m = re.search(r"/item/(\d+)\.html", u)
    if not m:
        m = re.search(r"item/(\d+)\.html", u)
    if not m:
        m = re.search(r"/i/(\d+)\.html", u)
    if m:
        return f"https://es.aliexpress.com/item/{m.group(1)}.html"
    # fallback: cortar a .html
    low = u.lower()
    pos = low.find(".html")
    if pos != -1:
        return u[:pos + 5]
    return u.split("?")[0]


def limpiar_url_segun_fuente(url_exp: str) -> str:
    """Elimina query de tracking/afiliado original según dominio."""
    if not url_exp:
        return ""

    url_exp = str(url_exp).strip().replace("&amp;", "&").replace("…", "...")
    url_limpia = url_exp

    # Amazon: siempre amazon.es/dp/<ASIN> (al expandir desde fuera de España Amazon redirige a amazon.com)
    if "amazon." in url_exp.lower():
        _es = afiliados.amazon_es(url_exp)
        if _es:
            return _es

    # AliExpress: reconstruimos canonical
    if "aliexpress" in url_exp.lower():
        # a veces viene URL url-encoded dentro de otra
        if "https%3A%2F%2F" in url_exp:
            decoded = urllib.parse.unquote(url_exp)
            m = re.search(r"(https://[^\s]+aliexpress\.[^\s]+?/item/\d+\.html)", decoded, re.I)
            if m:
                return normalizar_url_aliexpress(m.group(1))
        return normalizar_url_aliexpress(url_exp)

    # tiendas donde queremos quitar query
    tiendas_con_query = [
        "pccomponentes.com",
        "fnac.es",
        "amazon.es",
        "phonehouse.es",
        "dhgate.com",
        "tradingshenzhen.com",
        "mi.com",
        "powerplanetonline.com",
        "gshopper.com",
        "mediamarkt.",
    ]
    if any(tienda in url_exp.lower() for tienda in tiendas_con_query):
        url_limpia = url_exp.split("?")[0]

    # si por algún motivo viene con '...'
    if _contiene_ellipsis(url_limpia):
        url_limpia = url_limpia.split("...")[0].split("…")[0]

    return url_limpia.strip()


def unir_afiliado(url_base: str, aff: str) -> str:
    """Concatena el query de afiliado completo sin truncarlo ni romper '?'"""
    base = (url_base or "").strip().replace("&amp;", "&")
    a = (aff or "").strip()
    if not base or not a:
        return base

    # si por error el afiliado es una URL completa
    if a.lower().startswith("http"):
        return a

    if a[0] in "/#":   # trozo de ruta (p. ej. /ref=nosim?tag=...): se pega tal cual
        return base + a

    tiene_q = "?" in base
    if a.startswith("?"):
        return base + ("&" + a[1:] if tiene_q else a)
    if a.startswith("&"):
        return base + (a if tiene_q else "?" + a[1:])
    return base + ("&" + a if tiene_q else "?" + a)


def construir_url_con_mi_afiliado(fuente: str, url_base: str) -> str:
    f = (fuente or "").strip().lower()
    if f == "amazon":
        return unir_afiliado(url_base, AFF_AMAZON)
    if f == "aliexpress":
        # AliExpress: canonical + afiliado completo
        base = normalizar_url_aliexpress(url_base)
        return unir_afiliado(base, AFF_ALIEXPRESS)
    if f == "fnac":
        return unir_afiliado(url_base, AFF_FNAC)
    if f == "mediamarkt":
        return unir_afiliado(url_base, AFF_MEDIAMARKT)
    if f == "powerplanet":
        return unir_afiliado(url_base, AFF_POWERPLANET)
    if f == "gshopper":
        return unir_afiliado(url_base, AFF_GSHOPPER)
    if f == "tradingshenzhen":
        base = (url_base or "").split("?")[0]
        aff = (AFF_TRADINGSENZHEN or "").strip()
        # Permite configurar sólo el ID (p.ej. "176940") o el fragmento completo ("affp=176940")
        if aff and not aff.lower().startswith("http"):
            if "affp=" not in aff.lower():
                # si es sólo un token/ID, lo interpretamos como affp=<ID>
                if re.fullmatch(r"[A-Za-z0-9_-]+", aff):
                    aff = f"affp={aff}"
            # asegura que se concatena como query
            if not aff.startswith("?") and not aff.startswith("&"):
                aff = "?" + aff
        return unir_afiliado(base, aff)
    # ✅ NUEVO: DHGate
    if f == "dhgate":
        base = (url_base or "").split("?")[0]
        return unir_afiliado(base, AFF_DHGATE)
    # Resto de tiendas (El Corte Inglés, Miravia, Carrefour, Xiaomi Store...): módulo común
    return afiliados.con_mi_afiliado(url_base)


def asegurar_url_no_truncada(url: str, fuente: str) -> str:
    """Garantiza que no se guarde nada con '...' en ACF."""
    if not url:
        return ""
    u = url.replace("…", "...")
    if "..." not in u:
        return u
    # AliExpress: reconstruimos otra vez por seguridad
    if (fuente or "").strip().lower() == "aliexpress":
        base = normalizar_url_aliexpress(u)
        u2 = unir_afiliado(base, AFF_ALIEXPRESS)
        return u2.replace("…", "...")
    # resto: cortar al primer '...'
    return u.split("...")[0].rstrip("&?").strip()


def obtener_o_crear_categoria_con_imagen(nombre_cat, parent_id=0):
    try:
        search = wcapi.get("products/categories", params={"search": nombre_cat, "per_page": 100}).json()
        for cat in search:
            if clave_nombre(cat["name"]) == clave_nombre(nombre_cat) and cat["parent"] == parent_id:
                img_url = cat.get("image", {}).get("src", "") if cat.get("image") else ""
                return cat["id"], img_url
        data = {"name": nombre_cat, "parent": parent_id}
        new_cat = wcapi.post("products/categories", data).json()
        return new_cat.get("id", 0), ""
    except Exception:
        return 0, ""


_SUFIJOS_MODELO = {"pro", "ultra", "plus", "max", "s", "lite", "fe", "power", "play", "mini", "neo", "edge", "note", "x"}


def _norm_modelo(t: str) -> str:
    t = unicodedata.normalize("NFKD", str(t or "")).encode("ascii", "ignore").decode().lower()
    t = re.sub(r"\b\d{1,4}\s*(gb|tb)\b", " ", t)
    t = re.sub(r"\b(5g|4g|smartphone|movil|libre)\b", " ", t)
    return re.sub(r"[^a-z0-9]+", " ", t).strip()


def _mismo_modelo(candidato: str, nombre: str) -> bool:
    """Mismo modelo exacto: el candidato empieza por el nombre y no añade sufijos (Pro, Ultra, S...)."""
    c, n = _norm_modelo(candidato), _norm_modelo(nombre)
    if not n or not c:
        return False
    n_tokens = n.split()
    c_tokens = c.split()
    # el nombre puede llevar marca delante en el candidato (p. ej. 'xiaomi poco x8')
    for ini in range(0, min(3, len(c_tokens) - len(n_tokens) + 1)):
        if c_tokens[ini:ini + len(n_tokens)] == n_tokens:
            resto = c_tokens[ini + len(n_tokens):]
            return not (resto and resto[0] in _SUFIJOS_MODELO)
    return False


def _imagen_web(nombre: str) -> str:
    """Foto de un anuncio del mismo modelo ya publicado en la web (de otra tienda, no de Telegram)."""
    try:
        res = wcapi.get("products", params={"search": _norm_modelo(nombre) or nombre, "per_page": 50, "status": "publish"})
        if res.status_code != 200:
            return ""
        for p in res.json():
            origen = ""
            for m in p.get("meta_data", []) or []:
                if m.get("key") == "importado_de":
                    origen = str(m.get("value", ""))
            if "telegram" in origen.lower():
                continue
            if any(m.get("key") == "foto_origen" and str(m.get("value", "")).lower() in ("aliexpress", "dhgate", "anuncio")
                   for m in (p.get("meta_data") or [])):
                continue
            if _mismo_modelo(p.get("name", ""), nombre) and p.get("images"):
                return p["images"][0].get("src", "") or ""
    except Exception:
        pass
    return ""


def _imagen_powerplanet(nombre: str) -> str:
    try:
        r = requests.get("https://www.powerplanetonline.com/es/buscar",
                         params={"controller": "search", "s": nombre},
                         headers={"User-Agent": "Mozilla/5.0"}, timeout=20)
        if r.status_code != 200:
            return ""
        soup = BeautifulSoup(r.text, "html.parser")
        for art in soup.select("article, .product-miniature, .js-product-miniature"):
            titulo = art.select_one("h2, h3, .product-title, a[title]")
            img = art.select_one("img")
            if not titulo or not img:
                continue
            t = titulo.get("title") or titulo.get_text(" ", strip=True)
            if _mismo_modelo(t, nombre):
                src = img.get("data-full-size-image-url") or img.get("data-original") or img.get("data-src") or img.get("src") or ""
                if src.startswith("http"):
                    return src
    except Exception:
        pass
    return ""


def _imagen_phonehouse(nombre: str) -> str:
    try:
        r = requests.get("https://www.phonehouse.es/api/io/_v/api/intelligent-search/product_search",
                         params={"query": nombre, "count": 10, "page": 1},
                         headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"}, timeout=20)
        if r.status_code != 200:
            return ""
        for prod in r.json().get("products", []) or []:
            if _mismo_modelo(prod.get("productName", ""), nombre):
                for it in prod.get("items") or []:
                    for im in it.get("images") or []:
                        if im.get("imageUrl"):
                            return im["imageUrl"]
    except Exception:
        pass
    return ""


def _duplicado_por_enlace(existentes, url_sin_afiliado, memoria, capacidad):
    """Producto de chinabay.es o de Telegram con el MISMO enlace de tienda y la misma variante.
    Cada origen puede nombrar distinto el mismo artículo (p. ej. 'Redmi Note 14 Pro' y 'Redmi Note 14 Pro+'):
    si el enlace es idéntico es la misma oferta y no se duplica."""
    url = str(url_sin_afiliado or "").strip()
    if not url:
        return None
    for prod in existentes or []:
        m = {x.get("key"): x.get("value") for x in prod.get("meta_data", []) if isinstance(x, dict)}
        if (
            str(m.get("importado_de", "")).strip() in ("https://chinabay.es", "Telegram_Chinabay")
            and str(m.get("url_importada_sin_afiliado", "")).strip() == url
            and str(m.get("memoria", "")).strip() == str(memoria).strip()
            and str(m.get("capacidad", "")).strip() == str(capacidad).strip()
        ):
            return prod
    return None


def _imagen_chinabay(nombre: str) -> str:
    """Foto de la oferta del mismo modelo en chinabay.es (ficha /ofertas/smartphone/<modelo>/ o buscador)."""
    # Mismo acceso que usa china.py: la dirección sale del secreto SOURCE_URL_CHINABAY.
    hdr = {"User-Agent": "Mozilla/5.0"}
    base = "https://chinabay.es"
    try:
        _u = urllib.parse.urlparse(os.environ.get("SOURCE_URL_CHINABAY", "").strip())
        if _u.scheme and _u.netloc:
            base = f"{_u.scheme}://{_u.netloc}"
    except Exception:
        pass

    def og(html):
        m = re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)', html or "", flags=re.I) or \
            re.search(r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']', html or "", flags=re.I)
        return m.group(1).strip() if m else ""

    motivo_ficha = ""
    slug = ""
    try:
        slug = re.sub(r"[^a-z0-9]+", "-", unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode().lower()).strip("-")
        slug = re.sub(r"-(5g|4g)$", "", slug)
        if slug:
            r = requests.get(f"{base}/ofertas/smartphone/{slug}/", headers=hdr, timeout=20)
            motivo_ficha = f"ficha HTTP {r.status_code}"
            if r.status_code == 200:
                u = og(r.text)
                motivo_ficha = "ficha sin og:image válida"
                if u.startswith("http") and "uploads" in u:
                    return u
        r = requests.get(f"{base}/", params={"s": nombre}, headers=hdr, timeout=20)
        print(f"    ↳ Chinabay: {motivo_ficha if slug else 'sin slug'} | buscador HTTP {r.status_code}")
        if r.status_code == 200:
            soup = BeautifulSoup(r.text, "html.parser")
            for a_ in soup.select("a[href*='/oferta']"):
                t = a_.get("title") or a_.get_text(" ", strip=True)
                img = a_.select_one("img")
                if img and _mismo_modelo(t, nombre):
                    src = img.get("data-src") or img.get("src") or ""
                    if src.startswith("http") and "uploads" in src:
                        return re.sub(r"-\d{2,4}x\d{2,4}(\.\w+)$", r"\1", src)
    except Exception as e:
        print(f"    ↳ Chinabay: error {type(e).__name__}: {str(e)[:150]}")
    return ""


def _imagen_anuncio(url: str):
    """Foto principal de la propia ficha de AliExpress/DHgate. Devuelve (url_imagen, motivo_si_falla)."""
    if not url:
        return "", "sin URL"
    try:
        r = requests.get(url, timeout=25, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
        })
    except Exception as e:
        return "", f"error de red {type(e).__name__}"
    if r.status_code != 200:
        return "", f"HTTP {r.status_code}"
    html = r.text or ""
    candidatos = []
    for patron in (r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)',
                   r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']',
                   r'<meta[^>]+name=["\']twitter:image["\'][^>]+content=["\']([^"\']+)',
                   r'"imagePathList"\s*:\s*\[\s*"([^"]+)"',
                   r'"image"\s*:\s*"(https?:[^"]+)"'):
        m = re.search(patron, html, flags=re.I)
        if m:
            candidatos.append(m.group(1))
    for c in candidatos:
        c = c.replace("\\/", "/").strip()
        if c.startswith("//"):
            c = "https:" + c
        if not c.startswith("http"):
            continue
        # quitar el sufijo de miniatura de AliExpress (_220x220.jpg, _640x640.jpg_.webp...)
        c = re.sub(r"(\.(?:jpg|jpeg|png|webp))_\d{2,4}x\d{2,4}.*$", r"\1", c) if "alicdn" in c else c
        return c, ""
    return "", "la ficha no trae imagen (bloqueo o página sin datos)"


def buscar_foto_tienda(nombre: str, url_anuncio: str = "", fuente: str = ""):
    """Orden: anuncio ya en la web -> PowerPlanet -> Phone House -> ficha de AliExpress/DHgate. Nunca Telegram."""
    for origen, fn in (("web", _imagen_web), ("Chinabay", _imagen_chinabay), ("PowerPlanet", _imagen_powerplanet), ("Phone House", _imagen_phonehouse)):
        u = fn(nombre)
        if u:
            return u, origen
    u, motivo = _imagen_anuncio(url_anuncio)
    if u:
        return u, (fuente or "anuncio")
    print(f"    ↳ foto del anuncio no disponible: {motivo}")
    return "", ""


def _normalizar_espacios_nombre(s: str) -> str:
    return re.sub(r"\s+", " ", str(s or "")).strip()


def _token_base(tok: str) -> str:
    """Reduce un token a sus letras/números visibles, quitando marcas Unicode invisibles."""
    if not tok:
        return ""
    out = []
    for ch in unicodedata.normalize("NFKD", str(tok)):
        cat = unicodedata.category(ch)
        if cat in ("Mn", "Me", "Cf"):
            continue
        if ch.isalnum():
            out.append(ch)
    return "".join(out)


def _token_sin_letras_es_decorativo(tok: str) -> bool:
    """Detecta tokens iniciales decorativos como 1️⃣, 1), •, emojis, etc."""
    if not tok:
        return False

    t = str(tok).strip()
    if not t:
        return True

    base = _token_base(t)
    visible = "".join(
        ch for ch in unicodedata.normalize("NFKD", t)
        if unicodedata.category(ch) not in ("Mn", "Me", "Cf")
    ).strip()

    # Si contiene letras reales, no lo tocamos (p.ej. 1MORE, X200, iQOO)
    if any(ch.isalpha() for ch in base):
        return False

    # Token vacío o solo símbolos/emoji
    if not base:
        return True

    # Numeración corta típica de listas: 1, 2, 01, 10
    if base.isdigit() and len(base) <= 2:
        return True

    # Tokens muy cortos sin letras y con símbolos alrededor: (1), 1️⃣, 1., •
    if len(base) <= 3 and any(not ch.isalnum() for ch in visible):
        return True

    return False


def limpiar_prefijo_nombre(s: str) -> str:
    """Limpia prefijos de numeración/emoji típicos de mensajes de Telegram."""
    if not s:
        return ""

    s = _normalizar_espacios_nombre(s)

    # Quita ruido inicial obvio (balas, emojis, signos) pero sin comerse marcas válidas con letras
    while s:
        original = s
        s = re.sub(r"^[\s\u200b-\u200f\u2060\ufeff]+", "", s)
        s = re.sub(r"^[•·▪▫◦►▶★☆✅☑✔✳✴◆◇🔹🔸🔥💥📱📦🆕⭐]+\s*", "", s)
        s = re.sub(r"^\(?\d{1,2}\)?[.)-]+\s*", "", s)
        s = re.sub(r"^[^\w]+", "", s)
        s = _normalizar_espacios_nombre(s)
        if s == original:
            break

    partes = s.split()
    while len(partes) > 1 and _token_sin_letras_es_decorativo(partes[0]):
        partes = partes[1:]

    s = _normalizar_espacios_nombre(" ".join(partes))

    # Última red de seguridad: si el primer token sigue sin letras y es muy corto, lo quitamos.
    partes = s.split()
    if len(partes) > 1:
        tok0 = partes[0]
        base0 = _token_base(tok0)
        if not any(ch.isalpha() for ch in base0):
            visible0 = "".join(
                ch for ch in unicodedata.normalize("NFKD", tok0)
                if unicodedata.category(ch) not in ("Mn", "Me", "Cf")
            ).strip()
            if (not base0) or (base0.isdigit() and len(base0) <= 2) or (len(base0) <= 3 and any(not ch.isalnum() for ch in visible0)):
                s = _normalizar_espacios_nombre(" ".join(partes[1:]))

    return s

MARCAS_PERMITIDAS = [
    "Xiaomi",
    "Redmi",
    "Samsung",
    "Apple",
    "Meizu",
    "Redmagic",
    "Tcl",
    "Oppo",
    "Oneplus",
    "Vivo",
    "Nubia",
    "Motorola",
    "Honor",
    "Realme",
    "Poco",
    "Google",
    "Nothing",
    "Huawei",
]

PALABRAS_PROMO_NOMBRE = {
    "TOP", "TOP VENTAS", "SUPERVENTAS", "SUPERTOP", "MINIMO TOP",
    "MÍNIMO TOP", "OFERTA TOP", "OFERTA", "OFERTA FLASH", "OFERTA MINIMA",
    "HISTORICO", "HISTÓRICO", "EXCLUSIVA", "TOP SCORE", "POTENCIA",
    "NOVEDAD", "PRECIO TOP", "CHOLLO", "PROMO",
}


def _normalizar_clave_promo(s: str) -> str:
    s = unicodedata.normalize("NFKC", str(s or ""))
    s = re.sub(r"[^A-Za-zÁÉÍÓÚÜÑáéíóúüñ0-9 ]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip().upper()
    return s


def _es_nombre_promocional_basura(s: str) -> bool:
    clave = _normalizar_clave_promo(s)
    if not clave:
        return True
    if clave in PALABRAS_PROMO_NOMBRE:
        return True
    if clave.endswith(" TOP") and len(clave.split()) <= 3:
        return True
    return False


def _normalizar_marca(marca: str) -> str:
    m = re.sub(r"[^A-Za-z0-9]+", "", str(marca or "")).strip().lower()
    mapa = {x.lower(): x for x in MARCAS_PERMITIDAS}
    return mapa.get(m, m.capitalize())




def extraer_nombre_movil_desde_linea(linea: str):

    if not linea:
        return ""

    linea = str(linea)

    # eliminar icono info
    linea = re.sub(r'[ℹ️ℹⓘ🛈]+', ' ', linea)
    linea = re.sub(r'[\uFE0F\u200D]', '', linea)

    # EXTRAER DESDE PRIMERA MARCA VÁLIDA
    patron = (
        r'(' +
        '|'.join(re.escape(x) for x in MARCAS_PERMITIDAS) +
        r')\b.*'
    )

    m = re.search(patron, linea, re.I)

    if not m:
        return ""

    nombre = m.group(0).strip()

    # limpiar espacios
    nombre = re.sub(r'\s+', ' ', nombre).strip()

    # eliminar "i" residual del icono ℹ️
    nombre = re.sub(r'\s+[iI]$', '', nombre).strip()

    return nombre


def extraer_datos(texto):
    t_clean = texto.replace("**", "").replace("`", "").strip()
    lineas = [l.strip() for l in t_clean.split("\n") if l.strip()]
    if not lineas:
        return None

    nombre = ""

    def _es_parte_de_nombre(s: str) -> bool:
        if not s:
            return False
        s_str = s.strip()
        low = s_str.lower()
        if "http" in low or "www." in low:
            return False
        if ":" in s_str:
            return False
        if re.search(r"\b\d+[\.,]?\d*\s*€\b", s_str):
            return False
        for k in ("precio", "cup", "cupón", "cupon", "link", "ram", "rom", "cn version", "eu version", "visita", "síguenos", "siguenos", "follow"):
            if low.startswith(k):
                return False
        if re.match(r"^[\W_]+$", s_str):
            return False
        return True

    partes_nombre = []
    for linea in lineas:
        cand = extraer_nombre_movil_desde_linea(linea)

        # Ignora líneas/promos sueltas: [SUPERVENTAS], [OFERTA TOP], etc.
        if _es_nombre_promocional_basura(cand):
            continue

        if _es_parte_de_nombre(cand):
            partes_nombre.append(cand)
            break
        elif partes_nombre:
            break

    nombre = limpiar_prefijo_nombre(" ".join(partes_nombre)).strip()
    nombre = re.sub(r"\s+[iI]$", "", nombre).strip()
    if not nombre or _es_nombre_promocional_basura(nombre):
        return None

    # descartar tablets con palabra completa: PAD, IPAD, TAB
    if re.search(r"\b(PAD|IPAD|TAB)\b", nombre.upper()):
        return "SKIP_TABLET"
    if es_excluido(nombre):
        return "SKIP_TABLET"

    # Regla especial: iQOO (Vivo)
    try:
        _parts = nombre.split()
        _first_raw = _parts[0] if _parts else ""
        _first_clean = re.sub(r"[^A-Za-z0-9]+", "", _first_raw)
        if _first_clean.upper().startswith("IQ") and not nombre.strip().lower().startswith("vivo "):
            if _parts:
                _parts[0] = _first_clean.upper() if _first_clean else _parts[0].upper()
                nombre = "Vivo " + " ".join(_parts)
    except Exception:
        pass

    # RAM / ROM
    gigas = re.findall(r"(\d+)\s*GB", t_clean, re.I)
    memoria = f"{gigas[0]} GB" if len(gigas) >= 1 else "N/A"
    capacidad = f"{gigas[1]} GB" if len(gigas) >= 2 else "N/A"
    if memoria == "N/A" or capacidad == "N/A":
        return "SKIP_SPECS"

    # Regla especial: el Realme P4 5G real solo existe en 6/8 GB + 128/256 GB.
    # Un "Realme P4" de 4 GB + 64 GB es en realidad el P4 Lite.
    if re.fullmatch(r"(?i)realme p4", nombre.strip()) and memoria == "4 GB" and capacidad == "64 GB":
        nombre = "Realme P4 Lite"

    version = "GLOBAL Version" if "GLOBAL" in t_clean.upper() else "EU VERSION"

    # precio actual
    precio_actual = 0
    m_p = re.search(r"(\d+[.,]?\d*)\s*€", t_clean)
    if m_p:
        precio_actual = int(round(float(m_p.group(1).replace(",", "."))))

    # cupón
    codigo_de_descuento = "OFERTA: PROMO."

    # Detección robusta de cupón/código promocional.
    # Soporta variantes reales de Telegram como:
    # "Cod. Promo: SRES25", "Cod . Promo: SRES25", "Cod Promo: SRES25",
    # "Código: SRES25", "Cupón: SRES25" y variantes con símbolos/emoji.
    t_coupon = unicodedata.normalize("NFKC", t_clean)
    t_coupon = re.sub(r"[\u200b-\u200f\u2060\ufeff\uFE0F\u200D]", "", t_coupon)
    t_coupon = t_coupon.replace("：", ":")

    patron_cupon = (
        r"(?:"
        r"C[oó]d\s*\.?\s*Promo"
        r"|Cod\s*\.?\s*Promo"
        r"|C[oó]digo"
        r"|Codigo"
        r"|Cup[oó]n"
        r"|Cupon"
        r")"
        r"\s*[:\-]?\s*([A-Za-z0-9][A-Za-z0-9_-]{2,})"
    )

    m_c = re.search(patron_cupon, t_coupon, re.I)

    # Fallback línea a línea por si BeautifulSoup ha partido el texto con separadores raros.
    if not m_c:
        for linea_cupon in t_coupon.splitlines():
            linea_cupon = re.sub(r"\s+", " ", linea_cupon).strip()
            m_c = re.search(patron_cupon, linea_cupon, re.I)
            if m_c:
                break

    if m_c:
        codigo_de_descuento = m_c.group(1).strip()

    return nombre, memoria, capacidad, version, codigo_de_descuento, precio_actual


def calcular_precio_original(precio_actual: int, factor: float = 1.20) -> int:
    try:
        pa = float(precio_actual)
    except Exception:
        return 0
    if pa <= 0:
        return 0
    # Sin precio anterior real no se inventa ningun descuento: original == actual.
    return int(pa)


def detectar_fuente_por_url(url: str) -> str:
    u = (url or "").lower()
    if "powerplanetonline.com" in u:
        return "powerplanet"
    if "gshopper.com" in u:
        return "Gshopper"
    if "amazon.es" in u or "amazon." in u:
        return "Amazon"
    if "aliexpress" in u:
        return "AliExpress"
    if "mediamarkt" in u:
        return "MediaMarkt"
    if "fnac.es" in u:
        return "Fnac"
    if "phonehouse.es" in u or "phonehouse." in u:
        return "Phone House"
    if "tradingshenzhen.com" in u:
        return "TradingShenzhen"
    if "elcorteingles.es" in u:
        return "El Corte Inglés"
    if "miravia.es" in u:
        return "Miravia"
    if "carrefour.es" in u:
        return "Carrefour"
    if "pccomponentes.com" in u:
        return "PcComponentes"
    if "mi.com" in u:
        return "Xiaomi Store"
    # ✅ NUEVO: DHGate
    if "dhgate.com" in u:
        return "Dhgate"
    return "Tienda"


def expandir_url(url: str) -> str:
    if not url:
        return ""
    try:
        r = requests.get(url, allow_redirects=True, timeout=15, stream=True, headers={"User-Agent": "Mozilla/5.0"})
        return r.url
    except Exception:
        return url


def avisar_sin_foto(lista):
    """Imprime los productos sin foto y avisa por GitHub (issue con mención = correo al dueño).
    No necesita contraseñas: usa el GITHUB_TOKEN del workflow."""
    print("\n============================================================")
    print(f"📷 PRODUCTOS SIN FOTO (en borrador): {len(lista)}")
    for it in lista:
        print(f"- {it['nombre']} (ID: {it['id']}) | {it.get('estado','')} | oferta: {it.get('origen','')}")
    print("============================================================")
    token = os.environ.get("GITHUB_TOKEN", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not token or not repo:
        print("ℹ️ Sin GITHUB_TOKEN/GITHUB_REPOSITORY: no se envía aviso.")
        return
    titulo = "Tel_china: productos sin foto (en borrador)"
    hdr = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"}
    api = f"https://api.github.com/repos/{repo}"
    try:
        r = requests.get(f"{api}/issues", headers=hdr, params={"state": "open", "per_page": 100}, timeout=30)
        abierta = None
        if r.status_code == 200:
            for i in r.json():
                if i.get("title") == titulo and "pull_request" not in i:
                    abierta = i
                    break
        else:
            print(f"⚠️ No se pudo listar issues: HTTP {r.status_code}")
            return
        owner = repo.split("/")[0]
        cuerpo = f"@{owner} estos productos se han dejado en **borrador** porque no se ha encontrado foto:\n\n"
        cuerpo += "\n".join(f"- {it['nombre']} (ID {it['id']}) - [oferta]({it.get('origen','')})" for it in lista)
        cuerpo += "\n\nPon la foto destacada y publícalo, o déjalo: si la encuentra una ejecución futura, se publicará solo."
        firma = "|".join(sorted(str(it["id"]) for it in lista))
        if lista:
            if abierta is None:
                rr = requests.post(f"{api}/issues", headers=hdr, json={"title": titulo, "body": cuerpo + f"\n\n<!-- ids:{firma} -->"}, timeout=30)
                print(f"📧 Aviso creado (HTTP {rr.status_code})")
            elif f"ids:{firma}" not in (abierta.get("body") or ""):
                requests.patch(f"{api}/issues/{abierta['number']}", headers=hdr, json={"body": cuerpo + f"\n\n<!-- ids:{firma} -->"}, timeout=30)
                rr = requests.post(f"{api}/issues/{abierta['number']}/comments", headers=hdr, json={"body": cuerpo}, timeout=30)
                print(f"📧 Aviso actualizado (HTTP {rr.status_code})")
            else:
                print("ℹ️ Mismo listado que el aviso abierto: no se repite.")
        elif abierta is not None:
            requests.post(f"{api}/issues/{abierta['number']}/comments", headers=hdr, json={"body": "Ya no queda ningún producto sin foto."}, timeout=30)
            requests.patch(f"{api}/issues/{abierta['number']}", headers=hdr, json={"state": "closed"}, timeout=30)
            print("📧 Aviso cerrado: no quedan productos sin foto.")
    except Exception as e:
        print(f"⚠️ No se pudo enviar el aviso: {type(e).__name__}")


def enviar_email(asunto: str, cuerpo: str) -> None:
    try:
        _ = asunto, cuerpo
    except Exception:
        pass
    return


async def gestionar_obsoletos():
    print("\n🔍 INICIANDO GESTIÓN DE OBSOLETOS (Filtro: Telegram_Chinabay)...")
    try:
        productos = []
        pagina = 1
        while True:
            lote = wcapi.get("products", params={"per_page": 100, "page": pagina}).json()
            if not isinstance(lote, list) or not lote:
                break
            productos.extend(lote)
            if len(lote) < 100:
                break
            pagina += 1
        for p in productos:
            p_id = p["id"]
            p_nombre = p["name"]
            meta = {m["key"]: m["value"] for m in p.get("meta_data", [])}

            if meta.get("importado_de") == "Telegram_Chinabay":
                fecha_str = meta.get("fecha")
                if fecha_str:
                    try:
                        fecha_prod = datetime.strptime(fecha_str, "%Y-%m-%d")
                        dias_dif = (hoy_dt - fecha_prod).days
                        if dias_dif >= 5:
                            print(f"Obsoleto - fecha igual o superior a 5 días desde su creación: {p_nombre}")
                            wcapi.delete(f"products/{p_id}", params={"force": True})
                            summary_eliminados.append({"nombre": p_nombre, "id": p_id})
                        else:
                            print(f"No se elimina - fecha inferior a 5 días desde su creación: {p_nombre}")
                    except Exception:
                        pass
    except Exception as e:
        print(f"Error en obsoletos: {e}")


async def main():
    log_bloque_inicio()

    url_canal = os.getenv("TEL_SOURCE_URL", "").strip()
    if not url_canal:
        print("❌ Fuente no configurada (TEL_SOURCE_URL).")
        return

    print(f"📥 ORIGEN DATOS: Telegram (web) | TEL_SOURCE_URL: SI | src_hash={_url_fingerprint(url_canal)}")

    headers = {"User-Agent": "Mozilla/5.0"}
    response = requests.get(url_canal, headers=headers, timeout=20)
    soup = BeautifulSoup(response.text, "html.parser")
    mensajes = soup.find_all("div", class_="tgme_widget_message")
    print(f"Mensajes Telegram detectados: {len(mensajes)}")
    if len(mensajes) == 0:
        titulo = (soup.title.string.strip() if soup.title and soup.title.string else "")
        print("⚠️ AVISO: No se detectan bloques tgme_widget_message. La fuente puede NO ser Telegram Web o el HTML ha cambiado/bloqueado.")
        if titulo:
            th = hashlib.sha256(titulo.encode("utf-8", errors="ignore")).hexdigest()[:10]
            print(f"   ℹ️ Title_hash={th} (no se muestra el título por confidencialidad)")

    for msg in mensajes:
        texto_elem = msg.find("div", class_="tgme_widget_message_text")
        if not texto_elem:
            continue

        # Foto del mensaje de Telegram (viene como background-image en el enlace de la foto)
        foto_tg = ""
        foto_elem = msg.find("a", class_="tgme_widget_message_photo_wrap")
        if foto_elem:
            m_foto = re.search(r"url\(['\"]?(https?://[^'\")]+)", foto_elem.get("style", ""))
            if m_foto:
                foto_tg = m_foto.group(1)

        res_data = extraer_datos(texto_elem.get_text(separator="\n"))
        if res_data in ["SKIP_TABLET", "SKIP_SPECS"] or not res_data:
            continue

        nombre, memoria, capacidad, version, codigo_de_descuento, precio_actual = res_data
        nombre_raw = nombre
        nombre = limpiar_prefijo_nombre(nombre)
        nombre = _normalizar_espacios_nombre(nombre)
        nombre = re.sub(r"\s+[iI]$", "", nombre).strip()
        nombre = quitar_5g(nombre)

        precio_original = calcular_precio_original(precio_actual)

        # enlaces del mensaje (evitar t.me)
        links = [a["href"] for a in msg.find_all("a", href=True) if "t.me" not in a["href"]]
        if not links:
            continue
        enlace_de_compra_importado = links[0]

        # expandir (redirige a la URL final)
        url_oferta_sin_acortar = expandir_url(enlace_de_compra_importado)

        # fuente por dominio
        fuente = detectar_fuente_por_url(url_oferta_sin_acortar)
        if str(fuente).strip().lower() in FUENTES_EXCLUIDAS:
            continue

        # --- VERIFICACIÓN DE DUPLICADOS / ACTUALIZACIÓN ---
        # Regla estricta:
        # Solo es el mismo producto si coinciden estas 6 variables:
        # nombre + memoria + capacidad + importado_de + fuente + codigo_de_descuento.
        # Si coinciden, solo se actualizan precio_actual y precio_original si han cambiado.
        # Si alguna no coincide, se crea un producto nuevo.
        check_exists = wcapi.get("products", params={"search": nombre, "per_page": 50}).json()
        producto_existente_match = None
        comparaciones_woo = []

        for prod_existente in check_exists:
            nombre_existente_normalizado = clave_nombre(limpiar_prefijo_nombre(prod_existente["name"]))
            nombre_nuevo_normalizado = clave_nombre(limpiar_prefijo_nombre(nombre))
            metas_existentes = {m["key"]: m["value"] for m in prod_existente.get("meta_data", [])}

            cmp_nombre = nombre_existente_normalizado == nombre_nuevo_normalizado
            cmp_memoria = str(metas_existentes.get("memoria", "")).strip() == str(memoria).strip()
            cmp_capacidad = str(metas_existentes.get("capacidad", "")).strip() == str(capacidad).strip()
            cmp_importado = str(metas_existentes.get("importado_de", "")).strip() == "Telegram_Chinabay"
            cmp_fuente = str(metas_existentes.get("fuente", "")).strip().lower() == str(fuente).strip().lower()
            cmp_codigo = str(metas_existentes.get("codigo_de_descuento", "")).strip() == str(codigo_de_descuento).strip()

            comparaciones_woo.append({
                "id": prod_existente.get("id"),
                "nombre": prod_existente.get("name", ""),
                "nombre_ok": cmp_nombre,
                "memoria_ok": cmp_memoria,
                "capacidad_ok": cmp_capacidad,
                "importado_ok": cmp_importado,
                "fuente_ok": cmp_fuente,
                "codigo_ok": cmp_codigo,
                "memoria_existente": metas_existentes.get("memoria", ""),
                "capacidad_existente": metas_existentes.get("capacidad", ""),
                "importado_existente": metas_existentes.get("importado_de", ""),
                "fuente_existente": metas_existentes.get("fuente", ""),
                "codigo_existente": metas_existentes.get("codigo_de_descuento", ""),
                "precio_actual_existente": metas_existentes.get("precio_actual", ""),
                "precio_original_existente": metas_existentes.get("precio_original", ""),
            })

            if (
                cmp_nombre
                and cmp_memoria
                and cmp_capacidad
                and cmp_importado
                and cmp_fuente
                and cmp_codigo
            ):
                producto_existente_match = prod_existente
                break


        # Mismo proveedor que china.py (importado_de = https://chinabay.es): no se duplica.
        if producto_existente_match is None:
            _dup_cb = None
            for prod_existente in check_exists:
                _m = {m["key"]: m["value"] for m in prod_existente.get("meta_data", [])}
                if (
                    str(_m.get("importado_de", "")).strip() == "https://chinabay.es"
                    and clave_nombre(limpiar_prefijo_nombre(prod_existente["name"])) == clave_nombre(limpiar_prefijo_nombre(nombre))
                    and str(_m.get("memoria", "")).strip() == str(memoria).strip()
                    and str(_m.get("capacidad", "")).strip() == str(capacidad).strip()
                ):
                    _dup_cb = prod_existente
                    break
            if _dup_cb is not None:
                print(f"⏭️ '{nombre}' ya existe desde chinabay.es (ID: {_dup_cb['id']}). No se duplica.")
                summary_ignorados.append({"nombre": _dup_cb["name"], "id": _dup_cb["id"]})
                continue

        # limpiar afiliado original y reconstruir canonical si aplica
        url_importada_sin_afiliado = limpiar_url_segun_fuente(url_oferta_sin_acortar)

        if producto_existente_match is None:
            _dup_enl = _duplicado_por_enlace(check_exists, url_importada_sin_afiliado, memoria, capacidad)
            if _dup_enl is not None:
                print(f"⏭️ '{nombre}' ya existe con el mismo enlace como '{_dup_enl['name']}' (ID: {_dup_enl['id']}). No se duplica.")
                summary_ignorados.append({"nombre": _dup_enl["name"], "id": _dup_enl["id"]})
                continue

        # Precio original = "precio más bajo de los últimos 30 días antes del descuento" de la ficha de AliExpress
        # (solo al crear o cuando cambia el precio actual; si no se consigue, original = actual).
        if str(fuente).strip().lower() == "aliexpress":
            _cambia_precio = (producto_existente_match is None) or (
                str({m["key"]: m["value"] for m in producto_existente_match.get("meta_data", [])}.get("precio_actual", "")).strip() != str(precio_actual))
            if _cambia_precio:
                _previo, _motivo = precio_previo_aliexpress(url_importada_sin_afiliado)
                if _previo and _previo > precio_actual:
                    precio_original = _previo
                    print(f"7b) Precio original tomado de AliExpress (más bajo 30 días): {precio_original}")
                else:
                    print(f"7b) Precio previo de AliExpress no disponible ({_motivo or 'no es mayor que el actual'}): original = actual")

        # construir URL con TU afiliado (completa)
        url_sin_acortar_con_mi_afiliado = construir_url_con_mi_afiliado(fuente, url_importada_sin_afiliado)
        url_sin_acortar_con_mi_afiliado = asegurar_url_no_truncada(url_sin_acortar_con_mi_afiliado, fuente)

        # acortar para 'url_oferta'
        url_oferta = acortar_url(url_sin_acortar_con_mi_afiliado) if url_sin_acortar_con_mi_afiliado else ""
        if url_oferta and not (url_oferta.startswith("http://") or url_oferta.startswith("https://")):
            print(f"⚠️ Acortador devolvió valor no válido, se conserva URL larga: {url_oferta}")
            url_oferta = url_sin_acortar_con_mi_afiliado

        enviado_desde = "España" if fuente in ["AliExpress", "Aliexpress", "Amazon", "powerplanet", "Fnac", "MediaMarkt", "Phone House"] else "China"
        if enviado_desde == "España":
            enviado_desde_tg = "🇪🇸 España"
        elif enviado_desde == "Europa":
            enviado_desde_tg = "🇪🇺 Europa"
        else:
            enviado_desde_tg = "🇨🇳 China"

        # categorías
        marca = nombre.split(" ")[0]
        marca_normalizada = _normalizar_marca(marca)

        if marca_normalizada not in MARCAS_PERMITIDAS:
            print(f"⛔ PRODUCTO IGNORADO - MARCA NO PERMITIDA: {nombre}")
            continue

        marca = marca_normalizada
        id_padre, _ = obtener_o_crear_categoria_con_imagen(marca)
        id_hijo, imagen_subcategoria = obtener_o_crear_categoria_con_imagen(nombre, id_padre)

        foto_origen = "categoría" if imagen_subcategoria else ""
        _img_carpeta = url_imagen_carpeta(nombre)
        if _img_carpeta:
            # La foto propia de la carpeta imagenes/ gana siempre.
            imagen_subcategoria, foto_origen = _img_carpeta, "carpeta"
        elif not imagen_subcategoria:
            imagen_subcategoria, foto_origen = buscar_foto_tienda(nombre, url_importada_sin_afiliado, fuente)
        foto_tg = ""  # las fotos de Telegram no se usan

        # --- LOGS DETALLADOS (guardados a fichero) ---
        print("# --- LOGS DETALLADOS SOLICITADOS ---")
        print(f"Detectado {nombre}")
        print(f"0) Nombre RAW parser: {nombre_raw}")
        print(f"0b) Nombre normalizado final: {nombre}")
        print(f"1) Nombre: {nombre}")
        print(f"2) Memoria: {memoria}")
        print(f"3) Capacidad: {capacidad}")
        print(f"4) Versión: {version}")
        print(f"5) Fuente: {fuente}")
        print(f"6) Precio actual: {precio_actual}")
        print(f"7) Precio original: {precio_original}")
        print(f"8) Código de descuento: {codigo_de_descuento}")
        print(f"10) Imagen (subcategoría Woo): {'SI' if imagen_subcategoria else 'NO'} | origen: {foto_origen or 'ninguna'}")
        if imagen_subcategoria:
            print(f"10b) Imagen fichero: {_safe_filename_from_url(imagen_subcategoria)}")
        print(f"11) Enlace Importado: {enlace_de_compra_importado}")
        print(f"12) Enlace Expandido: {url_oferta_sin_acortar}")
        print(f"13) URL importada sin afiliado: {url_importada_sin_afiliado}")
        print(f"14) URL sin acortar con mi afiliado: {url_sin_acortar_con_mi_afiliado}")
        print(f"15) URL acortada con mi afiliado: {url_oferta}")
        print(f"16) Enviado desde: {enviado_desde}")
        print(f"17) Encolado para comparar con base de datos...")
        print("18) Comparación Woo por 6 variables:")
        print(f"    Nuevo -> Nombre='{nombre}' | Memoria='{memoria}' | Capacidad='{capacidad}' | Importado_de='Telegram_Chinabay' | Fuente='{fuente}' | Código='{codigo_de_descuento}' | Precio actual='{precio_actual}' | Precio original='{precio_original}'")
        if not comparaciones_woo:
            print("    Resultado: sin candidatos Woo por búsqueda de nombre.")
        else:
            for c in comparaciones_woo:
                print(
                    f"    Candidato ID {c['id']} '{c['nombre']}' -> "
                    f"Nombre={c['nombre_ok']} | "
                    f"Memoria={c['memoria_ok']} (Woo='{c['memoria_existente']}') | "
                    f"Capacidad={c['capacidad_ok']} (Woo='{c['capacidad_existente']}') | "
                    f"Importado_de={c['importado_ok']} (Woo='{c['importado_existente']}') | "
                    f"Fuente={c['fuente_ok']} (Woo='{c['fuente_existente']}') | "
                    f"Código={c['codigo_ok']} (Woo='{c['codigo_existente']}') | "
                    f"Precio actual Woo='{c['precio_actual_existente']}' | Precio original Woo='{c['precio_original_existente']}'"
                )
        if _contiene_ellipsis(url_sin_acortar_con_mi_afiliado):
            print("⚠️ ATENCIÓN: La URL con afiliado contiene '...' (no debería ocurrir tras normalización).")
        print("-" * 60)
        # -----------------------------------

        data = {
            "name": nombre,
            "type": "external",
            "status": "publish",
            "regular_price": str(precio_original),
            "sale_price": str(precio_actual),
            "external_url": url_oferta or url_sin_acortar_con_mi_afiliado or url_importada_sin_afiliado,
            "button_text": f"Comprar en {fuente}",
            "categories": [{"id": id_padre}, {"id": id_hijo}],
            "images": [{"src": imagen_subcategoria}] if imagen_subcategoria else [],
            "meta_data": [
                {"key": "_odm_nombre_original", "value": nombre_original(nombre)},
                {"key": "memoria", "value": memoria},
                {"key": "capacidad", "value": capacidad},
                {"key": "version", "value": version},
                {"key": "fuente", "value": fuente},
                {"key": "precio_actual", "value": str(precio_actual)},
                {"key": "precio_original", "value": str(precio_original)},
                {"key": "codigo_de_descuento", "value": codigo_de_descuento},
                {"key": "enlace_de_compra_importado", "value": enlace_de_compra_importado},
                {"key": "url_oferta_sin_acortar", "value": url_oferta_sin_acortar},
                {"key": "url_importada_sin_afiliado", "value": url_importada_sin_afiliado},
                {"key": "url_sin_acortar_con_mi_afiliado", "value": url_sin_acortar_con_mi_afiliado},
                {"key": "url_oferta", "value": url_oferta},
                {"key": "enviado_desde", "value": enviado_desde},
                {"key": "enviado_desde_tg", "value": enviado_desde_tg},
                {"key": "importado_de", "value": "Telegram_Chinabay"},
                {"key": "fecha", "value": hoy_dt.strftime("%Y-%m-%d")},
            ],
        }

        if producto_existente_match:
            exist_id = producto_existente_match["id"]
            metas_existentes = {m["key"]: m["value"] for m in producto_existente_match.get("meta_data", [])}
            cambios = []

            if str(metas_existentes.get("precio_actual", "")).strip() != str(precio_actual):
                cambios.append(f"precio_actual: {metas_existentes.get('precio_actual', '')} -> {precio_actual}")
            # El precio original no se compara: solo el precio actual decide si hay que actualizar.

            if cambios:
                payload_update = {
                    "type": "external",
                    "regular_price": str(precio_original),
                    "sale_price": str(precio_actual),
                    "external_url": url_oferta or url_sin_acortar_con_mi_afiliado or url_importada_sin_afiliado,
                    "button_text": f"Comprar en {fuente}",
                    "meta_data": data["meta_data"],
                }
                try:
                    wcapi.put(f"products/{exist_id}", payload_update)
                    print(f"♻️ ACTUALIZADO -> {nombre} (ID: {exist_id}) | Cambios: {', '.join(cambios)}")
                    summary_actualizados.append({
                        "nombre": nombre,
                        "id": exist_id,
                        "cambios": cambios,
                        "vars_match": {
                            "nombre": nombre,
                            "memoria": memoria,
                            "capacidad": capacidad,
                            "importado_de": "Telegram_Chinabay",
                            "fuente": fuente,
                            "codigo_de_descuento": codigo_de_descuento,
                        }
                    })
                except Exception as e:
                    print(f"❌ Error actualizando {nombre} (ID: {exist_id}): {e}")
                continue
            else:
                # Fotos: nunca de Telegram. Si la actual no viene de una tienda (sin marca 'foto_origen'),
                # se sustituye por la de tienda o se retira si no hay ninguna.
                metas_exist = {m.get("key"): m.get("value") for m in (producto_existente_match.get("meta_data") or [])}
                tiene_foto = bool(producto_existente_match.get("images"))
                foto_de_tienda = bool(metas_exist.get("foto_origen"))
                _buenas = ("categoría", "web", "Chinabay", "PowerPlanet", "Phone House", "carpeta")
                _origen_actual = str(metas_exist.get("foto_origen") or "")
                _mejorable = (foto_origen == "carpeta" and _origen_actual != "carpeta") or (bool(_origen_actual) and _origen_actual not in _buenas and foto_origen in _buenas)
                _marcado_sin_foto = str(metas_exist.get("sin_foto") or "") == "1"
                _estado_actual = str(producto_existente_match.get("status") or "")
                payload_foto = None
                if imagen_subcategoria and (not tiene_foto or not foto_de_tienda or _mejorable):
                    payload_foto = {"images": [{"src": imagen_subcategoria}], "meta_data": [{"key": "foto_origen", "value": foto_origen}]}
                    msg_ok = f"🖼️ FOTO PUESTA ({foto_origen}) -> {nombre} (ID: {exist_id})"
                    if _marcado_sin_foto:
                        # Estaba en borrador por no tener foto: ya la tiene, se publica.
                        payload_foto["status"] = "publish"
                        payload_foto["meta_data"].append({"key": "sin_foto", "value": ""})
                        msg_ok += " y PUBLICADO (salía de borrador)"
                elif not imagen_subcategoria and tiene_foto and not foto_de_tienda:
                    payload_foto = {"images": [], "status": "draft", "meta_data": [{"key": "sin_foto", "value": "1"}]}
                    msg_ok = f"🧹 FOTO DE TELEGRAM RETIRADA (sin foto de tienda disponible) -> {nombre} (ID: {exist_id}); pasa a BORRADOR"
                elif not imagen_subcategoria and not tiene_foto:
                    # Sigue sin foto: debe estar en borrador y marcado.
                    if _estado_actual != "draft" or not _marcado_sin_foto:
                        payload_foto = {"status": "draft", "meta_data": [{"key": "sin_foto", "value": "1"}]}
                        msg_ok = f"📝 SIN FOTO -> {nombre} (ID: {exist_id}) pasa a BORRADOR"
                if not imagen_subcategoria and (not tiene_foto or not foto_de_tienda):
                    summary_sin_foto.append({"nombre": nombre, "id": exist_id, "url": producto_existente_match.get("permalink", ""), "origen": url_importada_sin_afiliado, "estado": "en borrador"})
                if payload_foto is not None:
                    try:
                        res_foto = wcapi.put(f"products/{exist_id}", payload_foto)
                        cuerpo = {}
                        try:
                            cuerpo = res_foto.json()
                        except Exception:
                            pass
                        ok = res_foto.status_code in (200, 201) and (("images" not in payload_foto) or (bool(cuerpo.get("images")) == bool(payload_foto["images"])))
                        if ok:
                            print(msg_ok)
                            summary_actualizados.append({"nombre": nombre, "id": exist_id, "cambios": ["imagen actualizada" if "images" in payload_foto else "pasa a borrador (sin foto)"], "vars_match": {}})
                        else:
                            print(f"⚠️ FOTO NO ACTUALIZADA -> {nombre} (ID: {exist_id}) HTTP {res_foto.status_code} | {(res_foto.text or '')[:300]}")
                        continue
                    except Exception as e:
                        print(f"⚠️ No se pudo actualizar la foto de {nombre} (ID: {exist_id}): {e}")
                if str(producto_existente_match.get("name", "")).strip() != nombre:
                    try:
                        wcapi.put(f"products/{exist_id}", {"name": nombre})
                        print(f"✏️ RENOMBRADO: {producto_existente_match.get('name', '')} -> {nombre}")
                        summary_actualizados.append({"nombre": nombre, "id": exist_id, "cambios": ["nombre sin 5G"]})
                    except Exception as e:
                        print(f"⚠️ No se pudo renombrar ID {exist_id}: {e}")
                print(f"⏭️ El producto '{nombre}' ya existe. Sin cambios.")
                summary_ignorados.append({"nombre": producto_existente_match["name"], "id": exist_id})
                continue

        if imagen_subcategoria and foto_origen:
            data["meta_data"].append({"key": "foto_origen", "value": foto_origen})
        if not imagen_subcategoria:
            # Sin foto: se crea en borrador y se avisa al final de la ejecución.
            data["status"] = "draft"
            data["meta_data"].append({"key": "sin_foto", "value": "1"})

        # --- CREACIÓN CON REINTENTOS ---
        intentos, max_intentos, creado = 0, 10, False
        while intentos < max_intentos and not creado:
            intentos += 1
            try:
                res = wcapi.post("products", data)
                if res.status_code in [200, 201]:
                    p_res = res.json()
                    new_id = p_res["id"]
                    plink_raw = p_res.get("permalink", "")
                    plink_short = acortar_url(plink_raw) if plink_raw else ""
                    if not plink_short and plink_raw:
                        plink_short = plink_raw
                    if plink_short:
                        wcapi.put(f"products/{new_id}", {"meta_data": [{"key": "url_post_acortada", "value": plink_short}]})
                    summary_creados.append({"nombre": nombre, "id": new_id})
                    if not imagen_subcategoria:
                        summary_sin_foto.append({"nombre": nombre, "id": new_id, "url": plink_raw, "origen": url_importada_sin_afiliado, "estado": "creado en borrador"})

                    print(f"✅ CREADO -> {nombre} (ID: {new_id})")
                    print(f"14b) URL Post Acortada (WP): {plink_short}")
                    creado = True
                else:
                    try:
                        print(f"❌ Error creando producto intento {intentos}/{max_intentos}: HTTP {res.status_code} | {res.text}")
                    except Exception:
                        print(f"❌ Error creando producto intento {intentos}/{max_intentos}: HTTP {getattr(res, 'status_code', 'N/A')}")
                    time.sleep(15)
            except Exception as e:
                print(f"❌ Excepción creando producto intento {intentos}/{max_intentos}: {e}")
                time.sleep(15)

        await asyncio.sleep(15)

    await gestionar_obsoletos()

    # --- RESUMEN FINAL ---
    hoy_fmt2 = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    lineas_resumen = []
    lineas_resumen.append("\n============================================================")
    lineas_resumen.append(f"📋 RESUMEN DE EJECUCIÓN ({hoy_fmt2})")
    lineas_resumen.append("============================================================")

    lineas_resumen.append(f"\na) ARTICULOS CREADOS: {len(summary_creados)}")
    for item in summary_creados:
        lineas_resumen.append(f"- {item['nombre']} (ID: {item['id']})")

    lineas_resumen.append(f"\nb) ARTICULOS ELIMINADOS (OBSOLETOS): {len(summary_eliminados)}")
    for item in summary_eliminados:
        lineas_resumen.append(f"- {item['nombre']} (ID: {item['id']})")

    lineas_resumen.append(f"\nc) ARTICULOS ACTUALIZADOS: {len(summary_actualizados)}")
    for item in summary_actualizados:
        cambios = item.get('cambios') or []
        cambios_txt = ", ".join(cambios) if isinstance(cambios, list) else str(cambios)
        vars_match = item.get("vars_match", {})
        if vars_match:
            lineas_resumen.append(
                f"- {item['nombre']} (ID: {item['id']}): "
                f"nombre={vars_match.get('nombre', '')}; "
                f"memoria={vars_match.get('memoria', '')}; "
                f"capacidad={vars_match.get('capacidad', '')}; "
                f"importado_de={vars_match.get('importado_de', '')}; "
                f"fuente={vars_match.get('fuente', '')}; "
                f"codigo_de_descuento={vars_match.get('codigo_de_descuento', '')}; "
                f"{cambios_txt}"
            )
        else:
            lineas_resumen.append(f"- {item['nombre']} (ID: {item['id']}): {cambios_txt}".rstrip(": "))

    lineas_resumen.append(f"\nd) ARTICULOS IGNORADOS (SIN CAMBIOS): {len(summary_ignorados)}")
    for item in summary_ignorados:
        lineas_resumen.append(f"- {item['nombre']} (ID: {item['id']})")

    lineas_resumen.append("============================================================")
    resumen_txt = "\n".join(lineas_resumen)
    print(resumen_txt)

    avisar_sin_foto(summary_sin_foto)

    try:
        enviar_email(f"Reporte {hoy_fmt2}", resumen_txt)
    except Exception:
        pass


if __name__ == "__main__":
    asyncio.run(main())
