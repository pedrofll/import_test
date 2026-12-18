# scraper_compras.py
import os
from imagenes_carpeta import url_imagen_carpeta
import afiliados
from nombres import quitar_5g, clave_nombre, nombre_original, es_excluido
import time
import requests
import urllib.parse
import json
import re
import base64
from datetime import datetime
from html import unescape as _unescape
from bs4 import BeautifulSoup
from woocommerce import API

# --- CONFIGURACIÓN WORDPRESS desde variables de entorno ---
wcapi = API(
    url=os.environ.get("WP_URL", ""),
    consumer_key=os.environ.get("WP_KEY", ""),
    consumer_secret=os.environ.get("WP_SECRET", ""),
    version="wc/v3",
    timeout=60
)

# --- ORIGEN Y AFILIADOS desde variables de entorno ---
# No hay literales en el código: todo se lee desde variables de entorno o secrets.

# ============================================================
#   CONFIGURACIÓN ROBUSTA (BASE_URL, URLS_PAGINAS, IMPORTACIÓN)
# ============================================================
# 1) Intentar leer lista completa desde COMPRAS_URLS (secreto opcional)
#    Formato: url1,url2,url3
compras_urls_raw = os.environ.get("COMPRAS_URLS", "").strip()

if compras_urls_raw:
    # Si COMPRAS_URLS existe, se usa directamente
    URLS_PAGINAS = [u.strip().rstrip("/") for u in compras_urls_raw.split(",") if u.strip()]

    # BASE_URL derivado automáticamente de la primera URL
    # Ejemplo: https://XXX.com/ofertas/xiaomi → https://XXX.com
    primera = URLS_PAGINAS[0]
    BASE_URL = primera.split("/ofertas")[0].rstrip("/")

else:
    # 2) Fallback: usar URL principal desde secreto SOURCE_URL_COMPRAS
    url_principal = os.environ.get("SOURCE_URL_COMPRAS", "").strip().rstrip("/")
    if not url_principal:
        raise SystemExit("ERROR: Falta SOURCE_URL_COMPRAS o COMPRAS_URLS en variables de entorno")

    BASE_URL = url_principal.split("/ofertas")[0].rstrip("/")
    base_ofertas = f"{BASE_URL}/ofertas"

    # Mantener la URL principal tal cual, pero asegurar que siempre se añaden las subpáginas solicitadas
    URLS_PAGINAS = [url_principal]  # /telefonos es un catálogo sin tienda ni enlace: no hay ofertas que importar
    # Hay modelos (p. ej. iPhone 18 Pro, POCO M8) que solo salen en la página de su marca, no en /ofertas
    if url_principal.endswith("/ofertas"):
        URLS_PAGINAS += [f"{base_ofertas}/{_m}" for _m in ("apple", "samsung", "xiaomi", "poco")]

# 3) Identificador de importación (oculto)
#    Sirve para agrupar importaciones sin que lo vea el usuario; se usa en meta "importado_de".
ID_IMPORTACION = f"{BASE_URL}/ofertas/"


def _norm_import_id(v: str) -> str:
    """Normaliza el identificador de importación para evitar duplicados por / finales."""
    return (v or "").strip().rstrip("/")


ID_IMPORTACION_NORM = _norm_import_id(ID_IMPORTACION)

# Solo se importa del catálogo /telefonos: los primeros N modelos (los que salen antes de "Cargar más"),
# leyendo las tiendas de la ficha de cada uno. Con COMPRAS_SOLO_TELEFONOS=0 vuelve el funcionamiento anterior (/ofertas y marcas).
SOLO_TELEFONOS = os.environ.get("COMPRAS_SOLO_TELEFONOS", "1").strip() != "0"
MAX_MODELOS = int(os.environ.get("COMPRAS_MAX_MODELOS", "24") or 24)
if SOLO_TELEFONOS:
    URLS_PAGINAS = [f"{BASE_URL}/telefonos"]
ID_AFILIADO_ALIEXPRESS = os.environ.get("AFF_ALIEXPRESS", "")

def _unir_aff(url, aff):
    """Añade mi afiliado a la URL con ? o & según corresponda (el secreto puede venir con o sin ? / &)."""
    a = (aff or "").strip()
    if not a:
        return url
    if a[0] in "/#":   # el secreto es un trozo de ruta (p. ej. /ref=nosim?tag=...): se pega tal cual
        return url + a
    if a[0] in "?&":
        a = a[1:]
    return url + ("&" if "?" in url else "?") + a

ID_AFILIADO_MEDIAMARKT = os.environ.get("AFF_MEDIAMARKT", "")
ID_AFILIADO_AMAZON = os.environ.get("AFF_AMAZON", "")
ID_AFILIADO_FNAC = os.environ.get("AFF_FNAC", "")
ID_AFILIADO_XIAOMI_STORE = os.environ.get("AFF_XIAOMI_STORE", "")
ID_AFILIADO_ELCORTEINGLES = os.environ.get("AFF_ELCORTEINGLES", "")
# Phone House ya no tiene afiliación: los enlaces van limpios (…/p), se ignore o no AFF_PHONEHOUSE
ID_AFILIADO_PHONE_HOUSE = ""
ID_AFILIADO_MIRAVIA = os.environ.get("AFF_MIRAVIA", "")
ID_AFILIADO_CARREFOUR = ""  # Carrefour no tiene afiliación: enlace limpio, se ignore o no el secreto

def _con_afiliado(url, aff):
    """aff puede ser un enlace con {url} (se sustituye por la URL codificada, p. ej. un deeplink de Awin)
    o el trozo que se pega tal cual al final de la URL (igual que en las demás tiendas)."""
    if not aff:
        return url
    if "{url}" in aff:
        return aff.replace("{url}", urllib.parse.quote(url, safe=""))
    aff = aff.strip()
    if aff[:1] in ("/", "#"):
        return url + aff
    if aff[:1] in ("?", "&"):
        aff = aff[1:]
    return url + ("&" if "?" in url else "?") + aff
if ID_AFILIADO_PHONE_HOUSE and not ID_AFILIADO_PHONE_HOUSE.startswith("?") and not ID_AFILIADO_PHONE_HOUSE.startswith("&"):
    ID_AFILIADO_PHONE_HOUSE = "?" + ID_AFILIADO_PHONE_HOUSE

# Acumuladores globales
summary_creados = []
summary_eliminados = []
summary_ignorados = []
summary_actualizados = []

def limpiar_precio(texto):
    if not texto:
        return "0"
    return texto.replace("€", "").replace(".", "").replace(",", ".").strip()

def extraer_items_next_data(html: str):
    """Fallback para páginas Next.js: extrae items desde <script id="__NEXT_DATA__">.
    Devuelve una lista de dicts con claves similares a las usadas por el parser HTML.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
        script = soup.find("script", id="__NEXT_DATA__")
        if not script or not script.string:
            return []
        data = json.loads(script.string)

        candidatos = []

        def walk(x):
            if isinstance(x, dict):
                keys = {str(k).lower() for k in x.keys()}
                has_name = ("name" in keys) or ("title" in keys)
                has_url = ("url" in keys) or ("href" in keys) or ("link" in keys)
                has_price = any(k in keys for k in ("price","precio","saleprice","currentprice","precio_actual"))
                if has_name and has_url and has_price:
                    candidatos.append(x)
                for v in x.values():
                    walk(v)
            elif isinstance(x, list):
                for v in x:
                    walk(v)

        walk(data)

        items = []
        for c in candidatos:
            nombre = c.get("name") or c.get("title") or ""
            url_imp = c.get("url") or c.get("href") or c.get("link") or ""
            fuente = c.get("store") or c.get("merchant") or c.get("fuente") or c.get("shop") or ""
            img = c.get("image") or c.get("imageUrl") or c.get("img") or ""
            p_act = c.get("salePrice") or c.get("currentPrice") or c.get("price") or c.get("precio_actual") or c.get("precio") or ""
            p_reg = c.get("oldPrice") or c.get("regularPrice") or c.get("precio_original") or ""
            ram = c.get("ram") or c.get("memoria") or ""
            rom = c.get("rom") or c.get("storage") or c.get("capacidad") or ""
            specs = c.get("specs") or c.get("description") or ""

            items.append({
                "raw_nombre": str(nombre),
                "img_src": str(img),
                "specs_text": str(specs),
                "ram": str(ram),
                "rom": str(rom),
                "p_act": str(p_act),
                "p_reg": str(p_reg),
                "url_imp": str(url_imp),
                "fuente": str(fuente),
            })
        return items
    except Exception:
        return []

def acortar_url(url):
    if str(url).lower().startswith(("https://www.amazon.", "https://amazon.", "http://www.amazon.", "http://amazon.")):
        return url     # Amazon no admite acortadores de terceros: enlace directo con el tag
                              
                                                                                                   

    try:
        url_encoded = urllib.parse.quote(url, safe="")

                  
            
        r = requests.get(f"https://is.gd/create.php?format=simple&url={url_encoded}", timeout=8)
        texto = r.text.strip() if r.status_code == 200 else ""
        if texto and texto.lower().startswith(("http://", "https://")):
                            
               
                

                     
            
                                                                                                  
                                    
                               
                                                              
                                         
                                
               
                

                      
            
                                                                                              
                                                            
                               
                                                 
                                                                                                 
                                         
            return texto
               
                

        return url
    except:
        return url

def _expandir_url_raw(url: str) -> str:
    """
    Expande enlaces (redirects + acortadores + wrappers), con especial cuidado en:
      - Amazon: NO extraer del HTML (evita devolver sprites/recursos).
      - Tradedoubler PDT: pdt.tradedoubler.com/click?...url(ENCODED) -> extrae destino.
      - Awin: si aparece cread/pclick con 'ued=', se devuelve el destino real (tienda).
      - topesdg.link: intenta Location header (302) y, si no, extracción por HTML/JS.
    """
    if not url:
        return ""

    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36",
        "Accept-Language": "es-ES,es;q=0.9",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }

    SHORTENER_HOSTS = {
        "topesdg.link",
        "is.gd",
        "bit.ly",
        "t.co",
        "tinyurl.com",
        "cutt.ly",
        "rebrand.ly",
        "shorturl.at",
        "rb.gy",
        "amzn.to",
    }

    def _host(u: str) -> str:
        try:
            return (urllib.parse.urlparse(u).netloc or "").lower()
        except Exception:
            return ""

    def _is_amazon(h: str) -> bool:
        return ("amazon." in h) and (not h.startswith("images-") and "ssl-images-amazon" not in h)

    def _looks_like_resource(u: str) -> bool:
        ul = (u or "").lower()
        return ul.endswith((".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".css", ".js", ".ico"))

    def _extract_awin_destination(u: str) -> str:
        try:
            pu = urllib.parse.urlparse(u)
            host = (pu.netloc or "").lower()
            if "awin1.com" not in host:
                return ""
            qs = urllib.parse.parse_qs(pu.query)
            for k in ("ued", "url", "desturl", "destination"):
                if k in qs and qs[k]:
                    return urllib.parse.unquote(qs[k][0])
        except Exception:
            pass
        return ""

    def _unwrap_tradedoubler_pdt(u: str) -> str:
        # https://pdt.tradedoubler.com/click?a(3181447)p(270504)...url(ENCODED)
        try:
            if "pdt.tradedoubler.com/click" not in u:
                return u
            m = re.search(r"a\((\d+)\).*?p\((\d+)\).*?url\(([^)]+)\)", u)
            if not m:
                return u
            dest = urllib.parse.unquote(m.group(3))
            return dest if dest.startswith("http") else u
        except Exception:
            return u

    def _unwrap_query_wrappers(u: str) -> str:
        try:
            p = urllib.parse.urlparse(u)
            host = (p.netloc or "").lower()
            qs = urllib.parse.parse_qs(p.query)
            if "tradedoubler" in host and "url" in qs and qs["url"]:
                return urllib.parse.unquote(qs["url"][0])
            # Miravia: c.miravia.es/t/c.XXX?url=<producto>?sv1=... -> devuelve la ficha real del producto
            if host == "c.miravia.es":
                mm = re.search(r"[?&]url=(https?(?:://|%3A%2F%2F)[^&#]+)", u, re.I)
                if mm:
                    return urllib.parse.unquote(mm.group(1))
            if "tradetracker" in host and "u" in qs and qs["u"]:
                return urllib.parse.unquote(qs["u"][0])
        except Exception:
            pass
        return u

    def _extract_from_html(base_url: str, html: str) -> str:
        # Awin embed
        m = re.search(r'https?://www\.awin1\.com/(?:cread|pclick)\.php\?[^"\']+', html, re.I)
        if m:
            aw = m.group(0).strip()
            dest = _extract_awin_destination(aw)
            if dest:
                return dest

        # canonical
        m = re.search(r'rel=["\']canonical["\'][^>]*href=["\']([^"\']+)["\']', html, re.I)
        if m:
            return urllib.parse.urljoin(base_url, m.group(1).strip())

        # og:url
        m = re.search(r'property=["\']og:url["\'][^>]*content=["\']([^"\']+)["\']', html, re.I)
        if m:
            return urllib.parse.urljoin(base_url, m.group(1).strip())

        # meta refresh
        m = re.search(r'http-equiv=["\']refresh["\'][^>]*content=["\'][^"\']*url=([^"\']+)["\']', html, re.I)
        if m:
            return urllib.parse.urljoin(base_url, m.group(1).strip())

        # JS redirects
        for pat in [
            r'(?:window\.location|location\.href|document\.location)\s*=\s*["\']([^"\']+)["\']',
            r'location\.replace\(\s*["\']([^"\']+)["\']\s*\)',
        ]:
            m = re.search(pat, html, re.I)
            if m:
                return urllib.parse.urljoin(base_url, m.group(1).strip())

        # atob('...') base64
        m = re.search(r'atob\(\s*["\']([^"\']+)["\']\s*\)', html, re.I)
        if m:
            try:
                b64 = m.group(1).strip()
                pad = '=' * (-len(b64) % 4)
                decoded = base64.b64decode((b64 + pad).encode('utf-8', 'ignore')).decode('utf-8', 'ignore')
                mm = re.search(r'https?://[^\s"\']+', decoded, re.I)
                if mm:
                    return mm.group(0).strip()
            except Exception:
                pass

        # decodeURIComponent('...')
        m = re.search(r'decodeURIComponent\(\s*["\']([^"\']+)["\']\s*\)', html, re.I)
        if m:
            try:
                dec = urllib.parse.unquote(m.group(1).strip())
                mm = re.search(r'https?://[^\s"\']+', dec, re.I)
                if mm:
                    return mm.group(0).strip()
            except Exception:
                pass

        # URLs escapadas (https:\/\/...)
        m = re.search(r'https?:\\/\\/[^\s"\']+', html, re.I)
        if m:
            return m.group(0).replace('\\/','/').replace('\\','').strip()

        # Protocolo relativo //...
        m = re.search(r'//[^\s"\']+', html, re.I)
        if m:
            return "https:" + m.group(0).strip()

        # fallback URL razonable
        for cand in re.findall(r'https?://[^\s"\']+', html):
            c = cand.strip()
            if _looks_like_resource(c):
                continue
            ch = _host(c)
            if "ssl-images-amazon" in ch or ch.startswith("images-"):
                continue
            return c

        return base_url

    s = requests.Session()
    current = _unwrap_tradedoubler_pdt(url)

    for _ in range(10):
        current = _unwrap_query_wrappers(current)
        h_cur = _host(current)

        # Awin con 'ued=': el destino exacto ya viene en el enlace. Seguir la redirección
        # puede acabar en otro artículo (AliExpress cambia el ID), así que se usa tal cual.
        aw_directo = _extract_awin_destination(current)
        if aw_directo and not _looks_like_resource(aw_directo):
            return aw_directo

        # Preflight sin redirects (Location)
        if h_cur in SHORTENER_HOSTS:
            try:
                r0 = s.get(current, headers=headers, allow_redirects=False, timeout=20)
                loc = r0.headers.get("Location") or r0.headers.get("location")
                if loc:
                    current = urllib.parse.urljoin(current, loc)
                    aw = _extract_awin_destination(current)
                    if aw and not _looks_like_resource(aw):
                        return aw
                    continue
            except Exception:
                pass

        try:
            r = s.get(current, headers=headers, allow_redirects=True, timeout=25)
        except Exception:
            return current

        final_url = getattr(r, "url", "") or current

        # Awin destino directo
        aw = _extract_awin_destination(final_url)
        if aw and not _looks_like_resource(aw):
            return aw

        unwrapped = _unwrap_query_wrappers(final_url)
        if unwrapped != final_url:
            current = unwrapped
            continue

        h_final = _host(final_url)

        if _is_amazon(h_final) or _is_amazon(h_cur):
            return final_url

        content_type = (r.headers.get("Content-Type") or "").lower()
        if final_url == current and r.status_code == 200 and ("text/html" in content_type or "text/plain" in content_type or content_type == ""):
            if h_final in SHORTENER_HOSTS or any(x in h_final for x in ["tradedoubler", "tradetracker", "awin1.com"]):
                extracted = _extract_from_html(final_url, r.text or "")
                if extracted and extracted != current and not _looks_like_resource(extracted):
                    aw2 = _extract_awin_destination(extracted)
                    if aw2 and not _looks_like_resource(aw2):
                        return aw2
                    current = extracted
                    continue

        return final_url

    return current


# --- GESTIÓN DE CATEGORÍAS ---
TIENDAS_ESPANA = [
    "pccomponentes",
    "aliexpress plaza",
    "mediamarkt",
    "amazon",
    "fnac",
    "phone house",
    "powerplanet",
]


_RE_ASIN = re.compile(r"/(?:dp|gp/product)/([A-Z0-9]{10})(?=/|$)", re.I)

def _amazon_es(url_imp, url_exp):
    """Enlace limpio de Amazon España (https://www.amazon.es/dp/<ASIN>) o '' si no se encuentra.
    Al expandir desde fuera de España, Amazon redirige el enlace amazon.es a amazon.com (con otro producto) o a una
    búsqueda. Ese destino no vale: se usa el enlace amazon.es original o el que Amazon guarda en 'ar_su'."""
    cands = []
    for u in (url_imp, url_exp):
        if not u:
            continue
        cands.append(u)
        try:
            for v in urllib.parse.parse_qs(urllib.parse.urlparse(u).query).get("ar_su", []):
                cands.append(v)
        except Exception:
            pass
    for u in cands:
        try:
            pu = urllib.parse.urlparse(u)
            if pu.netloc.lower().endswith("amazon.es"):
                m = _RE_ASIN.search(pu.path)
                if m:
                    return f"https://www.amazon.es/dp/{m.group(1).upper()}"
        except Exception:
            continue
    return ""

def expandir_url(url: str) -> str:
    exp = _expandir_url_raw(url)
    if "amazon." in urllib.parse.urlparse(url or "").netloc.lower() or "amazon." in urllib.parse.urlparse(exp or "").netloc.lower():
        return _amazon_es(url, exp) or exp
    return exp

_RE_GB_URL = re.compile(r"(?<!\d)(\d{1,4})[-_ ]?(gb|tb)(?![a-z])")

def _variante_distinta_en_url(url, ram, rom):
    """True si el propio enlace de la tienda dice otra RAM o almacenamiento que la variante indicada
    (p. ej. .../galaxy-a37-5g-6gb-128gb para una ficha que lo da como 8/128). Si el enlace no lo dice, no se puede saber."""
    try:
        path = urllib.parse.unquote(urllib.parse.urlparse(url or "").path).lower()
        toks = [int(n) * (1024 if u == "tb" else 1) for n, u in _RE_GB_URL.findall(path)]
        ram_n = int(re.search(r"\d+", ram).group())
        m = re.search(r"(\d+)\s*(TB|GB)", rom, re.I)
        rom_n = int(m.group(1)) * (1024 if m.group(2).upper() == "TB" else 1)
    except Exception:
        return False
    rams = {t for t in toks if t < 32}
    stor = {t for t in toks if t >= 32}
    return bool((rams and ram_n not in rams) or (stor and rom_n not in stor))

def detectar_enviado_desde(fuente):
    return "España" if (fuente or "").strip().lower() in TIENDAS_ESPANA else ""


def bandera_enviado_desde(enviado_desde):
    return {
        "España": "🇪🇸 España",
        "Europa": "🇪🇺 Europa",
        "China": "🇨🇳 China",
    }.get(enviado_desde or "", "")


def detectar_version(nombre, fuente):
    return "Global Version"


def _wc_get_paginas(endpoint, params=None, intentos=4):
    """Todas las páginas de un listado de WooCommerce, con reintentos.
    Devuelve None si alguna página no se pudo leer: es mejor no tocar nada que trabajar con datos a medias
    (se crearían duplicados o se retirarían como obsoletos productos que siguen en la web)."""
    items = []
    page = 1
    while True:
        data = None
        for k in range(intentos):
            try:
                r = wcapi.get(endpoint, params={**(params or {}), "per_page": 100, "page": page})
                d = r.json()
                if r.status_code == 200 and isinstance(d, list):
                    data = d
                    break
                if isinstance(d, dict) and "invalid_page_number" in str(d.get("code", "")):
                    data = []
                    break
            except Exception:
                pass
            time.sleep(5 * (k + 1))
        if data is None:
            print(f"   ⚠️ No se pudo leer '{endpoint}' (página {page}) tras {intentos} intentos.", flush=True)
            return None
        if not data:
            return items
        items.extend(data)
        page += 1

def obtener_todas_las_categorias():
    return _wc_get_paginas("products/categories")

def resolver_jerarquia(nombre_completo, cache_categorias):
    palabras = nombre_completo.split()
    nombre_padre = palabras[0]
    nombre_hijo = nombre_completo
    id_cat_padre = None
    id_cat_hijo = None
    foto_final = None

    for cat in cache_categorias:
        if cat['name'].lower() == nombre_padre.lower() and cat['parent'] == 0:
            id_cat_padre = cat['id']
            break
    if not id_cat_padre:
        res = wcapi.post("products/categories", {"name": nombre_padre}).json()
        id_cat_padre = res.get('id') or (res.get('data') or {}).get('resource_id')  # 'term_exists': ya existía
        if not id_cat_padre:
            raise RuntimeError(f"no se pudo crear/obtener la categoría '{nombre_padre}': {str(res)[:120]}")
        if res.get('id'):
            cache_categorias.append(res)

    for cat in cache_categorias:
        if cat['name'].lower() == nombre_hijo.lower() and cat['parent'] == id_cat_padre:
            id_cat_hijo = cat['id']
            if cat.get('image') and cat['image'].get('src'):
                foto_final = cat['image']['src']
            break
    if not id_cat_hijo:
        res = wcapi.post("products/categories", {"name": nombre_hijo, "parent": id_cat_padre}).json()
        id_cat_hijo = res.get('id') or (res.get('data') or {}).get('resource_id')
        if not id_cat_hijo:
            raise RuntimeError(f"no se pudo crear/obtener la categoría '{nombre_hijo}': {str(res)[:120]}")
        if res.get('id'):
            cache_categorias.append(res)
    
    return id_cat_padre, id_cat_hijo, foto_final

# --- FASE 1: SCRAPING ---
_DRIVER = None

def _cerrar_navegador():
    global _DRIVER
    try:
        if _DRIVER is not None:
            _DRIVER.quit()
    except Exception:
        pass
    _DRIVER = None

def _html_renderizado(url, espera=30, css="ul.grid li a[href]"):
    """La web de origen pinta los productos con JavaScript (el HTML trae solo un esqueleto de carga).
    Abre la página en Chrome y espera a que aparezcan las tarjetas."""
    global _DRIVER
    try:
        if _DRIVER is None:
            from selenium import webdriver
            from selenium.webdriver.chrome.options import Options
            opts = Options()
            for a in ("--headless=new", "--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu",
                      "--window-size=1400,1000", "--lang=es-ES"):
                opts.add_argument(a)
            opts.add_argument("--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
            _DRIVER = webdriver.Chrome(options=opts)
            _DRIVER.set_page_load_timeout(60)
        _DRIVER.get(url)
        fin = time.time() + espera
        while time.time() < fin:
            if _DRIVER.find_elements("css selector", css):
                time.sleep(2)
                break
            time.sleep(1)
        return _DRIVER.page_source or ""
    except Exception as e:
        print(f"   ⚠️ No se pudo abrir el navegador: {type(e).__name__}: {str(e)[:120]}", flush=True)
        return ""

_MARCAS_MAYUS = {"HONOR","REDMI","POCO","REALME","VIVO","OPPO","ONEPLUS","MOTOROLA","XIAOMI","SAMSUNG","GOOGLE"}

def _normalizar_nombre(raw):
    """'Xiaomi REDMI Note 17 5G' -> 'Redmi Note 17 5G'; 'POCO F9 Pro' -> 'Poco F9 Pro'; 'HONOR 600' -> 'Honor 600'."""
    pal = []
    for w in raw.split():
        w = w[:1].upper() + w[1:]
        if w.upper() in _MARCAS_MAYUS:
            w = w.capitalize()
        pal.append(w)
    n = " ".join(pal)
    if re.match(r"^Xiaomi (Redmi|Poco)\b", n):
        n = n[len("Xiaomi "):]
    return quitar_5g(n)

# Parámetros de seguimiento/afiliado de la web de origen (awin, utm...). Los que identifican el producto
# (p. ej. modelCode en Samsung o skucode en HONOR) no coinciden con ninguno y se conservan.
_PARAMS_RASTREO = re.compile(
    r"^(utm_.*|aw.*|cid|wi|clickref\d*|sv_.*|sv\d+|gad_.*|gclid|fbclid|irclickid|ran(mid|eaid|siteid)|affid|aff_.*|mc_.*|cmp)$", re.I)

def _quitar_rastreo(url):
    try:
        pu = urllib.parse.urlparse(url)
        q = [(k, v) for k, v in urllib.parse.parse_qsl(pu.query, keep_blank_values=True) if not _PARAMS_RASTREO.match(k)]
        return urllib.parse.urlunparse(pu._replace(query=urllib.parse.urlencode(q, safe=":/,"), fragment=""))
    except Exception:
        return url

_RE_RASTREO_FNAC = re.compile(r"^(oref|sv_.*|aw.*|origin|sn|utm_.*|clickref\d*)$", re.I)

def _limpiar_fnac(url):
    """Fnac: quita el seguimiento de comprasmart (oref, sv_campaign_id, awc, origin...): el producto ya lo identifica la ruta.
    Si no, al añadir mi afiliado quedaría sv_campaign_id duplicado y la comisión podría ir a comprasmart."""
    try:
        pu = urllib.parse.urlparse(url)
        q = [(k, v) for k, v in urllib.parse.parse_qsl(pu.query, keep_blank_values=True) if not _RE_RASTREO_FNAC.match(k)]
        return urllib.parse.urlunparse(pu._replace(query=urllib.parse.urlencode(q, safe=":/,"), fragment=""))
    except Exception:
        return url.split("?")[0]

_TIENDAS_URL_LIMPIA = ("miravia.es", "carrefour.es", "powerplanetonline.com", "pccomponentes.com", "phonehouse.es",
                       "mi.com", "amazon.es", "elcorteingles.es", "mediamarkt.es")

def _limpiar_enlace_tienda(url, fuente):
    """Quita el seguimiento de comprasmart (awin, sv_campaign_id, utm...) para que no quede su afiliado.
    Devuelve '' si el enlace no lleva a un producto concreto."""
    u = (url or "").strip()
    if not u:
        return ""
    host = urllib.parse.urlparse(u).netloc.lower()
    if "aliexpress." in host:
        m = re.search(r"/item/(\d+)", u)
        return f"https://es.aliexpress.com/item/{m.group(1)}.html" if m else u.split("?")[0]
    if any(host == d or host.endswith("." + d) for d in _TIENDAS_URL_LIMPIA):
        u = u.split("?")[0]
        if "phonehouse.es" in host and not u.rstrip("/").endswith("/p"):
            return ""  # listado genérico, no es la ficha del móvil
        if "miravia.es" in host and not re.match(r"https?://(www\.)?miravia\.es/p/", u):
            return ""  # portada o redirección genérica, no es la ficha del móvil
        return u
    # Resto de tiendas (Samsung Store, HONOR Store, PCBox, Joom...): se quita el afiliado de la web de origen
    # y se deja lo que identifica el producto. Fnac se trata aparte (_limpiar_fnac).
    if "fnac." in host:
        return _limpiar_fnac(u)
    return _quitar_rastreo(u)


# ---------------------------------------------------------------------------
#  Ofertas por tienda desde la ficha de cada modelo (/telefonos/<modelo>)
#  El listado /ofertas solo trae 1-2 tiendas por modelo; la ficha trae todas, cada una con su enlace.
# ---------------------------------------------------------------------------
MAX_OFERTAS_POR_VARIANTE = 5
OBSOLETO_TRAS_AUSENCIAS = int(os.environ.get("COMPRAS_OBSOLETO_TRAS_AUSENCIAS", "1") or 1)   # ejecuciones seguidas sin ninguna oferta antes de retirar el producto
_CLAVES_SOSPECHOSAS = set()   # ofertas que hoy vienen con un precio absurdo: si ya estaban en la web, se retiran a la primera
_REFS_SOSPECHOSAS = {}   # 'nombre|ram|rom' -> precio anterior (tachado) de una tarjeta rechazada por precio absurdo; sirve de referencia al leer la ficha
_FICHAS_FALLIDAS = set()   # modelos cuya ficha no se pudo leer hoy: no se retiran sus productos como obsoletos
_RE_EXCLUIDO_FICHA = re.compile(r"\bdreame\b", re.I)
_FUENTES_ES_6 = ["MediaMarkt", "AliExpress", "PcComponentes", "Fnac", "Amazon", "Phone House"]

def _num_eur(txt):
    m = re.search(r"(\d[\d\.]*)(?:,(\d+))?\s*€", txt or "")
    if not m:
        return None
    ent = m.group(1).replace(".", "")
    return float(f"{ent}.{m.group(2)}") if m.group(2) else float(ent)

def _variante(txt):
    """'12/256GB' -> ('12 GB', '256 GB'); '12/1TB' -> ('12 GB', '1TB')."""
    m = re.search(r"(\d+)\s*/\s*(\d+)\s*(GB|TB)", txt or "", re.I)
    if not m:
        return None
    ram = f"{m.group(1)} GB"
    rom = f"{m.group(2)}TB" if m.group(3).upper() == "TB" else f"{m.group(2)} GB"
    return ram, rom

def _fmt_precio(v):
    return str(int(v)) if float(v).is_integer() else f"{v:.2f}"

_FUENTE_CANON = {"aliexpress": "AliExpress", "aliexpress plaza": "AliExpress"}

# AliExpress ya lo trae el importador del portal (precios verificados con la ficha). Aquí se salta: el precio del listado no es fiable.
FUENTES_EXCLUIDAS = {x.strip().lower() for x in os.environ.get("EXCLUIR_FUENTES", "aliexpress").split(",") if x.strip()}


def _canon_fuente(f):
    """En las filas de la ficha la tienda es 'AliExpress'; en el listado es 'AliExpress Plaza'. Misma tienda; se guarda siempre como 'AliExpress'."""
    f = re.sub(r"\s+", " ", (f or "")).strip()
    return _FUENTE_CANON.get(f.lower(), f)

# --- Filtros de ofertas que no son el móvil (precio imposible o enlace de otro producto) ---
PRECIO_MIN_MOVIL = 80.0       # ningún móvil nuevo de la web cuesta menos
PRECIO_MIN_IPHONE = 150.0     # ni un iPhone
_RE_SLUG_VALIDO = re.compile(r"[a-z]{3,}(?:-[a-z0-9]+){2,}")

def _precio_imposible(nombre, precio):
    """True si el precio es absurdo para un móvil (accesorios, juegos o errores de la tienda)."""
    try:
        v = float(str(precio).replace(",", "."))
    except (TypeError, ValueError):
        return False
    minimo = PRECIO_MIN_IPHONE if "iphone" in (nombre or "").lower() else PRECIO_MIN_MOVIL
    return 0 < v < minimo

def _enlace_de_otro_producto(nombre, url):
    """True si la URL tiene un nombre legible (pccomponentes, fnac, carrefour...) y no contiene ni la mitad
    de las palabras del modelo: p. ej. 'pokemon-escudo-nintendo-switch' para un iPhone 13.
    Las URL opacas (amazon /dp/, miravia /p/, awin) no se pueden juzgar y se dejan pasar."""
    try:
        ruta = urllib.parse.unquote(urllib.parse.urlparse(url).path).lower()
    except Exception:
        return False
    ruta = re.sub(r"[^a-z0-9/]+", "-", ruta.replace("é", "e").replace("á", "a").replace("í", "i").replace("ó", "o").replace("ú", "u"))
    slug = max(ruta.split("/"), key=len, default="").strip("-")
    if not _RE_SLUG_VALIDO.fullmatch(slug):
        return False
    palabras = [w for w in re.split(r"[^a-z0-9]+", (nombre or "").lower()) if w and w not in ("5g", "4g")]
    if not palabras:
        return False
    if "".join(palabras) in slug.replace("-", ""):
        return False             # 'vivo x300 fe' <-> 'vivo-x300fe-...': mismo modelo escrito pegado
    en_slug = sum(1 for w in palabras if w in slug.split("-"))
    return en_slug < max(1, (len(palabras) + 1) // 2)

def _mediana(xs):
    xs = sorted(xs)
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0

def extraer_ofertas_ficha(html):
    """Lee el bloque 'Mejores precios y ofertas del <móvil>' de la ficha.
    Devuelve (ofertas, info). Cada oferta: {fuente, p_act, p_reg, ram, rom, cup, url_imp, pct}.
    - Tarjeta destacada (la mejor, con cupón): trae su precio anterior (p. ej. 750 €), que sirve de referencia de esa variante.
    - Filas por tienda: solo traen el % de descuento (algunas ni eso). El precio anterior es el de referencia de la
      variante (el de la tarjeta o, si no hay, la mediana de lo que sale de los % de las filas). Una fila SIN % no lleva
      precio anterior: no se inventa descuento.
    info = {"bloque": bool, "sin_variante": filas sin RAM/almacenamiento (p. ej. móviles sin esa info)}"""
    info = {"bloque": False, "sin_variante": 0}
    soup = BeautifulSoup(html, "lxml")
    h2 = next((h for h in soup.find_all("h2") if re.search(r"mejores precios", h.get_text(" "), re.I)), None)
    if h2 is None or h2.parent is None:
        return [], info
    info["bloque"] = True
    caja = h2.parent
    refs = {}      # (ram, rom) -> precio anterior de referencia (tarjeta destacada)
    ofertas = []

    for card in caja.find_all("div", recursive=False):
        a = card.find("a", href=True)
        if a is None:
            continue
        m = re.search(r"En\s+(.+?)\s+por\s", a.get_text(" ", strip=True))
        var = _variante(card.get_text(" ", strip=True))
        precio = _num_eur(a.get_text(" ", strip=True))
        if not (m and var and precio):
            continue
        tachado = card.select_one(".line-through")
        p_reg = _num_eur(tachado.get_text(" ", strip=True)) if tachado else None
        btn = card.find("button")
        cup = btn.get_text(strip=True) if btn else ""
        if not re.fullmatch(r"[A-Za-z0-9_-]{3,20}", cup or ""):
            cup = "OFERTA PROMO"
        if p_reg and p_reg > precio:
            refs[var] = p_reg
        ofertas.append({"fuente": _canon_fuente(m.group(1)), "p_act": precio, "p_reg": p_reg if (p_reg and p_reg >= precio) else precio,
                        "ram": var[0], "rom": var[1], "cup": cup, "url_imp": a["href"], "pct": None, "fila": False})

    for li in caja.select("ul > li"):
        a = li.find("a", href=True)
        ps = li.find_all("p")
        if a is None or not ps:
            continue
        precio = _num_eur(a.get_text(" ", strip=True))
        var = _variante(li.get_text(" ", strip=True))
        if not precio:
            continue
        if not var:
            info["sin_variante"] += 1
            continue
        mp = re.search(r"(\d+(?:,\d+)?)\s*%", li.get_text(" ", strip=True))
        pct = float(mp.group(1).replace(",", ".")) if mp else None
        ofertas.append({"fuente": _canon_fuente(ps[0].get_text(" ", strip=True)), "p_act": precio, "p_reg": None, "ram": var[0],
                        "rom": var[1], "cup": "OFERTA PROMO", "url_imp": a["href"], "pct": pct, "fila": True})

    # Referencia por variante: la de la tarjeta destacada o, si no hay, la mediana de lo que dicen los % de las filas
    derivados = {}
    for o in ofertas:
        if o["fila"] and o["pct"] and 0 < o["pct"] < 90:
            derivados.setdefault((o["ram"], o["rom"]), []).append(o["p_act"] / (1 - o["pct"] / 100.0))
    for k, v in derivados.items():
        if k not in refs:
            refs[k] = round(_mediana(v) / 10.0) * 10.0

    for o in ofertas:
        if not o["fila"]:
            continue
        if not (o["pct"] and 0 < o["pct"] < 90):
            # La fila no trae %: se usa el precio de referencia de esa misma variante que da la web de origen
            # (el de la tarjeta destacada o el que sale de los % de las otras tiendas), si es razonable.
            ref = refs.get((o["ram"], o["rom"]))
            o["p_reg"] = ref if (ref and ref > o["p_act"] and o["p_act"] >= 0.4 * ref) else o["p_act"]
            continue
        ref = refs.get((o["ram"], o["rom"]))
        propio = round(o["p_act"] / (1 - o["pct"] / 100.0) / 10.0) * 10.0
        # la referencia común solo vale si cuadra con el % de esta fila (el % viene redondeado: margen de 4 puntos)
        if ref and ref > o["p_act"] and abs((1 - o["p_act"] / ref) - o["pct"] / 100.0) <= 0.04:
            o["p_reg"] = ref
        else:
            o["p_reg"] = propio
        if o["p_reg"] < o["p_act"]:
            o["p_reg"] = o["p_act"]
    return ofertas, info

def _enlaces_oferta(fuente, url_imp):
    """Del enlace de la ficha al enlace limpio de la tienda y al propio con mi afiliado (misma lógica que el listado).
    Devuelve (url_exp, sin_afiliado, con_mi_afiliado, url_oferta_acortada) o None si no se puede limpiar."""
    url_exp = expandir_url(url_imp)
    host = urllib.parse.urlparse(url_exp or "").netloc.lower()
    if not url_exp or any(x in host for x in ("awin1.com", "topesdg.link", "is.gd", "tradedoubler")):
        return None
    fn = (fuente or "").strip().lower()
    u = url_exp
    if fuente == "MediaMarkt":
        u = url_exp.split("?")[0]
    elif fuente == "AliExpress":
        u = url_exp.split(".html")[0] + ".html" if ".html" in url_exp else url_exp.split("?")[0]
    elif fuente == "Fnac":
        if "&sv_" in url_exp:
            u = url_exp.split("&sv_")[0] + "&"
        elif "?sv_" in url_exp:
            u = url_exp.split("?sv_")[0]
        else:
            u = url_exp.split("?")[0]
    elif fuente in ["PcComponentes", "Amazon", "Phone House"] or fn == "xiaomi store" or fn == "joom" or "joom.com/" in url_exp:
        u = url_exp.split("?")[0]
    u = _limpiar_enlace_tienda(u, fuente)
    if not u:
        return None
    if fuente == "MediaMarkt" and ID_AFILIADO_MEDIAMARKT:
        con = _unir_aff(u, ID_AFILIADO_MEDIAMARKT)
    elif fuente == "AliExpress" and ID_AFILIADO_ALIEXPRESS:
        con = _unir_aff(u, ID_AFILIADO_ALIEXPRESS)
    elif fuente == "Fnac" and ID_AFILIADO_FNAC:
        aff = ID_AFILIADO_FNAC
        if u.endswith("&") and aff.startswith("?"):
            aff = aff[1:]
        elif ("?" in u) and aff.startswith("?") and (not u.endswith("&")):
            aff = "&" + aff[1:]
        con = f"{u}{aff}"
    elif fuente == "Amazon" and ID_AFILIADO_AMAZON:
        con = _unir_aff(u, ID_AFILIADO_AMAZON)
    elif fuente == "Phone House" and ID_AFILIADO_PHONE_HOUSE:
        con = _unir_aff(u, ID_AFILIADO_PHONE_HOUSE)
    elif fuente == "Xiaomi Store" and ID_AFILIADO_XIAOMI_STORE:
        con = _unir_aff(u, ID_AFILIADO_XIAOMI_STORE)
    elif fuente == "El Corte Inglés" and ID_AFILIADO_ELCORTEINGLES:
        con = _con_afiliado(u, ID_AFILIADO_ELCORTEINGLES)
    elif fuente == "Miravia" and ID_AFILIADO_MIRAVIA:
        con = _con_afiliado(u, ID_AFILIADO_MIRAVIA)
    elif fuente == "Carrefour" and ID_AFILIADO_CARREFOUR:
        con = _con_afiliado(u, ID_AFILIADO_CARREFOUR)
    else:
        con = afiliados.con_mi_afiliado(u)
    return url_exp, u, con, acortar_url(con)

def _html_ficha(url):
    for _ in range(2):
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0", "Accept-Language": "es-ES,es;q=0.9"}, timeout=40)
            if r.status_code == 200 and re.search(r"mejores precios", r.text, re.I):
                return r.text
        except Exception:
            pass
        time.sleep(1.5)
    return _html_renderizado(url, espera=20, css="ul > li a[href][rel*=sponsored]")

def _anadir_ofertas_de_fichas(productos_por_clave, modelos):
    """modelos: {url_ficha: (nombre, imagen)}. Por cada modelo, hasta MAX_OFERTAS_POR_VARIANTE tiendas por variante
    (RAM/almacenamiento), las más baratas, una oferta por tienda."""
    print("-" * 60)
    print(f"Fichas de modelo: {len(modelos)}. Se leen las tiendas de cada una (máx. {MAX_OFERTAS_POR_VARIANTE} por variante)...", flush=True)
    nuevas = 0
    for url_ficha, (nombre, img) in modelos.items():
        time.sleep(0.4)
        html_f = _html_ficha(url_ficha)
        ofertas, info = extraer_ofertas_ficha(html_f) if html_f else ([], {"bloque": False, "sin_variante": 0})
        if not ofertas:
            if info["bloque"] and info["sin_variante"]:
                print(f"   ℹ️ {nombre}: la ficha no indica RAM/almacenamiento ({info['sin_variante']} tiendas); no se puede crear una oferta por variante.", flush=True)
            else:
                _FICHAS_FALLIDAS.add(clave_nombre(nombre))
                print(f"   ⚠️ {nombre}: no se pudieron leer las tiendas de la ficha ({url_ficha}). Sus productos actuales no se retiran hoy.", flush=True)
            continue
        por_var = {}
        for o in ofertas:
            por_var.setdefault((o["ram"], o["rom"]), []).append(o)
        for (ram, rom), lista in por_var.items():
            lista.sort(key=lambda x: x["p_act"])
            usadas = {k for k in productos_por_clave if k.startswith(f"{nombre}|{ram}|{rom}|".lower())}
            # Precio anterior que el listado ya da para este modelo y variante (p. ej. 1.400 € del Xiaomi 18 Pro 12/256)
            ref_listado = 0.0
            for k in usadas:
                try:
                    ref_listado = max(ref_listado, float(productos_por_clave[k]["p_reg"]))
                except (TypeError, ValueError, KeyError):
                    pass
            if ref_listado:
                for o in lista:
                    if o["p_reg"] <= o["p_act"] < ref_listado and o["p_act"] >= 0.4 * ref_listado:
                        o["p_reg"] = ref_listado
            huecos = MAX_OFERTAS_POR_VARIANTE - len(usadas)
            for o in lista:
                if huecos <= 0:
                    break
                fuente = o["fuente"]
                if (fuente or "").strip().lower() in FUENTES_EXCLUIDAS:
                    continue
                clave = f"{nombre}|{ram}|{rom}|{fuente}".lower()
                if clave in _CLAVES_SOSPECHOSAS:
                    print(f"   ⏭️ {nombre} ({fuente}): el listado ya la rechazó por precio sospechoso. No se importa desde la ficha.", flush=True)
                    continue
                if clave in usadas:
                    try:
                        mas_barata = o["p_act"] < float(productos_por_clave[clave]["p_act"]) - 0.5
                    except (TypeError, ValueError, KeyError):
                        mas_barata = False
                    if not mas_barata:
                        continue
                    huecos += 1      # sustituye a una oferta que ya ocupaba hueco: no consume otro
                otros = [x["p_act"] for x in lista if x is not o]
                frente = o["p_reg"] if (o["p_reg"] and o["p_reg"] > o["p_act"]) else None
                if otros:
                    mediana_otros = _mediana(otros)
                    if frente is None or mediana_otros > frente:
                        frente = mediana_otros
                ref_rechazada = _REFS_SOSPECHOSAS.get(f"{nombre}|{ram}|{rom}".lower(), 0.0)
                if ref_rechazada and (frente is None or ref_rechazada > frente):
                    frente = ref_rechazada
                if _precio_imposible(nombre, o["p_act"]):
                    print(f"   ⏭️ {nombre} ({fuente}): precio imposible para un móvil ({o['p_act']} €). No se importa.", flush=True)
                    _CLAVES_SOSPECHOSAS.add(clave)
                    continue
                if frente and o["p_act"] < 0.35 * frente:
                    print(f"   ⏭️ {nombre} ({fuente}): precio sospechoso ({o['p_act']} frente a {_fmt_precio(frente)} en las demás tiendas). No se importa.", flush=True)
                    _CLAVES_SOSPECHOSAS.add(clave)
                    continue
                enl = _enlaces_oferta(fuente, o["url_imp"])
                if enl is None:
                    print(f"   ⏭️ {nombre} ({fuente}): enlace que no lleva a la ficha del móvil. No se importa.", flush=True)
                    continue
                url_exp, sin_afil, con_afil, url_oferta = enl
                if _enlace_de_otro_producto(nombre, sin_afil):
                    print(f"   ⏭️ {nombre} ({fuente}): el enlace es de otro producto ({sin_afil}). No se importa.", flush=True)
                    _CLAVES_SOSPECHOSAS.add(clave)
                    continue
                if _variante_distinta_en_url(sin_afil, ram, rom):
                    print(f"   ⏭️ {nombre} {ram}/{rom} ({fuente}): el enlace es de otra variante de memoria. No se importa.", flush=True)
                    _CLAVES_SOSPECHOSAS.add(clave)
                    continue
                ver = "Versión Global" if fuente in _FUENTES_ES_6 else "Global Version"
                p_act, p_reg = _fmt_precio(o["p_act"]), _fmt_precio(o["p_reg"])
                print(f"Detectado {nombre} (ficha del modelo)")
                print(f"1) Nombre: {nombre}  2) Memoria: {ram}  3) Capacidad: {rom}  4) Versión: {ver}  5) Fuente: {fuente}")
                print(f"6) Precio actual: {p_act}  7) Precio original: {p_reg}  8) Código de descuento: {o['cup']}")
                print(f"13) URL importada sin afiliado: {sin_afil}")
                print(f"15) URL acortada con mi afiliado: {url_oferta}")
                print("17) Encolado para comparar con base de datos...")
                print("-" * 60)
                productos_por_clave[clave] = {
                    "nombre": nombre, "p_act": p_act, "p_reg": p_reg, "ram": ram, "rom": rom, "ver": ver, "fuente": fuente,
                    "cup": o["cup"], "url_exp": url_exp, "url_imp": o["url_imp"], "url_importada_sin_afiliado": sin_afil,
                    "url_sin_acortar_con_mi_afiliado": con_afil, "url_oferta": url_oferta, "imagen": img,
                    "enviado_desde": "España", "enviado_desde_tg": "🇪🇸 España", "paginas_origen": {"ficha"},
                }
                usadas.add(clave)
                huecos -= 1
                nuevas += 1
    print(f"✅ Ofertas añadidas desde las fichas de modelo: {nuevas}", flush=True)

MARCAS_CATALOGO = ("xiaomi", "apple", "vivo", "samsung", "realme", "poco", "oppo", "redmi")
MAX_PAGINAS_MARCA = 30

def _modelos_de_marcas():
    """Recorre /marcas/<marca> (con su paginación) y devuelve {url_ficha: (nombre, imagen)} solo de móviles.
    Las tablets (Pad, iPad, Tab) y el resto de categorías (relojes, auriculares...) no se añaden."""
    encontrados = {}
    for marca in MARCAS_CATALOGO:
        total = 0
        for pag in range(1, MAX_PAGINAS_MARCA + 1):
            url = f"{BASE_URL}/marcas/{marca}" + (f"/page/{pag}" if pag > 1 else "")
            html_r = _html_renderizado(url, css="ul.grid li a[href^='/telefonos/'] img")
            if not html_r:
                break
            soup = BeautifulSoup(html_r, "lxml")
            n_pag = 0
            for a in soup.select("a[href^='/telefonos/']"):
                if a.find_parent("li") is None or a.select_one("img") is None:
                    continue
                n_pag += 1
                p_nom = a.select_one("p.font-bold") or a.select_one("p")
                txt = p_nom.get_text(" ", strip=True) if p_nom else a.get_text(" ", strip=True)
                txt = re.split(r"\s+Desde\s", txt)[0].strip()
                if not txt:
                    continue
                nombre = _normalizar_nombre(txt)
                if any(k in nombre.upper() for k in ["TAB", "IPAD", "PAD"]) or _RE_EXCLUIDO_FICHA.search(nombre) or es_excluido(nombre):
                    continue
                im = a.select_one("img")
                src = im.get("src") or ""
                if "url=" in src:
                    q = urllib.parse.parse_qs(urllib.parse.urlparse(src).query)
                    src = q["url"][0] if "url" in q else src
                encontrados.setdefault(urllib.parse.urljoin(BASE_URL + "/", a["href"]), (nombre, src))
            total += n_pag
            if n_pag == 0:
                break   # a partir de aquí la marca solo trae otras categorías
        print(f"   Marca {marca}: {total} móviles en el catálogo", flush=True)
    print(f"✅ Móviles de las páginas de marca: {len(encontrados)}", flush=True)
    return encontrados

def obtener_datos_remotos():
    print("--- FASE 1: ESCANEANDO COMPRAS SMARTPHONE ---")

    def _label_pagina(url: str) -> str:
        try:
            path = urllib.parse.urlparse(url).path.rstrip("/")
            if not path:
                return "root"
            # /ofertas, /ofertas/apple, /ofertas/samsung, ...
            if path.endswith("/ofertas"):
                return "ofertas"
            return path.split("/")[-1] or "ofertas"
        except Exception:
            return "ofertas"

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept-Language": "es-ES,es;q=0.9",
    }

    # Deduplicamos por (nombre + ram + rom + fuente) para evitar dobles altas si el mismo producto aparece
    # en varias páginas (ofertas + marca, etc.). Para trazabilidad, acumulamos el/los orígenes en 'paginas_origen'.
    productos_por_clave = {}
    modelos_fichas = {}
    fuentes_6_principales = ["MediaMarkt", "AliExpress", "PcComponentes", "Fnac", "Amazon", "Phone House"]

    if not URLS_PAGINAS:
        print("ERROR: No hay URLs configuradas. Define SOURCE_URL_COMPRAS o COMPRAS_URLS.")
        return []

    for idx, url_listado in enumerate(URLS_PAGINAS, start=1):
        label = _label_pagina(url_listado)
        print("-" * 60)
        print(f"Escaneando listado ({idx}/{len(URLS_PAGINAS)}): {url_listado}")

        try:
            r = requests.get(url_listado, headers=headers, timeout=30)
            html_pagina = r.text
            if "animate-pulse" in html_pagina or "a.text-white" not in html_pagina and 'href="/telefonos/' not in html_pagina:
                print("   ℹ️ La página carga los productos con JavaScript; se abre en el navegador...", flush=True)
                html_r = _html_renderizado(url_listado)
                if html_r:
                    html_pagina = html_r
            soup = BeautifulSoup(html_pagina, "lxml")
            items = soup.select("ul.grid li")
            print(f"✅ Items detectados: {len(items)}")
            _n_modelos = 0
            for _it in items:
                if SOLO_TELEFONOS and _n_modelos >= MAX_MODELOS:
                    break
                try:
                    _a = _it.select_one("a[href^='/telefonos/']")
                    if _a is not None:
                        _n_modelos += 1      # cuenta las tarjetas del catálogo en orden, también las que luego se descartan
                    _p = _a.select_one("p.font-bold") if _a else None
                    if _a is not None and _p is not None:
                        _nom = _normalizar_nombre(_p.get_text(strip=True))
                        _im = _it.select_one("img")
                        _src = _im["src"] if _im and _im.get("src") else ""
                        if "url=" in _src:
                            _q = urllib.parse.parse_qs(urllib.parse.urlparse(_src).query)
                            _src = _q["url"][0] if "url" in _q else _src
                        if not any(k in _nom.upper() for k in ["TAB", "IPAD", "PAD"]) and not _RE_EXCLUIDO_FICHA.search(_nom):
                            modelos_fichas.setdefault(urllib.parse.urljoin(url_listado, _a["href"]), (_nom, _src))
                except Exception:
                    continue

            if SOLO_TELEFONOS:
                print(f"✅ Catálogo /telefonos: {_n_modelos} tarjetas leídas; se usarán las tiendas de {len(modelos_fichas)} modelos (tope {MAX_MODELOS}; se saltan tablets y marcas excluidas).", flush=True)
                continue

            # Fallback Next.js: si el HTML no trae <li> (hidrata por JS), sacamos datos de __NEXT_DATA__
            items_json = []
            if len(items) == 0:
                items_json = extraer_items_next_data(html_pagina)
                print(f"✅ Items detectados (__NEXT_DATA__): {len(items_json)}")

            motivos = {}
            n_antes = len(productos_por_clave)
            validos = 0
            for item in items:
                try:
                    link_el = item.select_one("a.text-white")
                    if not link_el:
                        # Diseño actual: <a href="/telefonos/slug"><p class="font-bold">Nombre</p>...
                        a0 = item.select_one("a[href]")
                        if a0 and (a0.get("href") or "").startswith("/telefonos/"):
                            link_el = a0.select_one("p.font-bold") or a0.select_one("p")
                    if not link_el:
                        motivos["no es un móvil"] = motivos.get("no es un móvil", 0) + 1
                        continue

                    raw_nombre = link_el.get_text(strip=True)
                    nombre = _normalizar_nombre(raw_nombre)

                    if any(k in nombre.upper() for k in ["TAB", "IPAD", "PAD"]):
                        continue
                    if es_excluido(nombre):
                        continue

                    img = item.select_one("img")
                    img_src = img["src"] if img else ""
                    if "url=" in img_src:
                        parsed_img = urllib.parse.parse_qs(urllib.parse.urlparse(img_src).query)
                        if "url" in parsed_img:
                            img_src = parsed_img["url"][0]

                    specs_text = item.select_one("p.text-sm").get_text(strip=True) if item.select_one("p.text-sm") else ""
                    parts = specs_text.split("·")[0].replace("GB", "").split("/")
                    if len(parts) < 2:
                        motivos["sin RAM/ROM en p.text-sm"] = motivos.get("sin RAM/ROM en p.text-sm", 0) + 1
                        continue

                    ram_part = parts[0].strip()
                    rom_part = parts[1].strip()
                    ram = ram_part if "TB" in ram_part else f"{ram_part} GB"
                    rom = rom_part if "TB" in rom_part else f"{rom_part} GB"

                    _p_el = item.select_one("p.text-fluor-green, p.text-brand-green")
                    if not _p_el:
                        motivos["sin precio"] = motivos.get("sin precio", 0) + 1
                        continue
                    p_act = limpiar_precio(_p_el.get_text(strip=True))
                    p_reg = limpiar_precio(item.select_one("span.line-through").get_text(strip=True)) if item.select_one("span.line-through") else p_act

                    btn = item.select_one("a.bg-fluor-green, a[target=_blank]")
                    if not btn or not btn.get("href"):
                        motivos["sin botón de tienda"] = motivos.get("sin botón de tienda", 0) + 1
                        continue
                    url_imp = btn["href"]
                    url_exp = expandir_url(url_imp)

                    fuente = re.sub(r"^\s*Cómpralo en\s*", "", btn.get_text(" ", strip=True)).strip() or "Tienda"
                    if fuente.lower() == "aliexpress":
                        fuente = "AliExpress"
                    fuente_norm = (fuente or "").strip().lower()
                    if fuente_norm in FUENTES_EXCLUIDAS:
                        continue
                    url_importada_sin_afiliado = url_exp

                    # Normalización de URL sin parámetros según fuente
                    if fuente == "MediaMarkt":
                        url_importada_sin_afiliado = url_exp.split("?")[0]
                    elif fuente == "AliExpress":
                        url_importada_sin_afiliado = (
                            url_exp.split(".html")[0] + ".html" if ".html" in url_exp else url_exp.split("?")[0]
                        )
                    elif fuente == "Fnac":
                        url_importada_sin_afiliado = _limpiar_fnac(url_exp)
                    elif fuente in ["PcComponentes", "Amazon", "Phone House"]:
                        url_importada_sin_afiliado = url_exp.split("?")[0]
                    elif fuente_norm == "xiaomi store":
                        url_importada_sin_afiliado = url_exp.split("?")[0]
                    elif fuente_norm == "joom" or "joom.com/" in (url_exp or ""):
                        url_importada_sin_afiliado = url_exp.split("?")[0]
                    else:
                        url_importada_sin_afiliado = url_exp

                    # Seguridad extra: Joom siempre sin query
                    if (fuente_norm == "joom") or ("joom.com/" in (url_exp or "")):
                        url_importada_sin_afiliado = (url_exp or "").split("?")[0]

                    url_importada_sin_afiliado = _limpiar_enlace_tienda(url_importada_sin_afiliado, fuente)
                    if not url_importada_sin_afiliado:
                        motivos["enlace genérico (no es la ficha del móvil)"] = motivos.get("enlace genérico (no es la ficha del móvil)", 0) + 1
                        print(f"   ⏭️ {nombre} ({fuente}): enlace que no lleva a la ficha del móvil. No se importa.", flush=True)
                        continue

                    # Construir URL con afiliado usando variables de entorno
                    if fuente == "MediaMarkt" and ID_AFILIADO_MEDIAMARKT:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_MEDIAMARKT)
                    elif fuente == "AliExpress" and ID_AFILIADO_ALIEXPRESS:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_ALIEXPRESS)
                    elif fuente == "Fnac" and ID_AFILIADO_FNAC:
                        aff = ID_AFILIADO_FNAC
                        if url_importada_sin_afiliado.endswith("&") and aff.startswith("?"):
                            aff = aff[1:]
                        elif ("?" in url_importada_sin_afiliado) and aff.startswith("?") and (not url_importada_sin_afiliado.endswith("&")):
                            aff = "&" + aff[1:]
                        url_sin_acortar_con_mi_afiliado = f"{url_importada_sin_afiliado}{aff}"
                    elif fuente == "Amazon" and ID_AFILIADO_AMAZON:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_AMAZON)
                    elif fuente == "Phone House" and ID_AFILIADO_PHONE_HOUSE:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_PHONE_HOUSE)
                    elif fuente == "Xiaomi Store" and ID_AFILIADO_XIAOMI_STORE:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_XIAOMI_STORE)
                    elif fuente == "El Corte Inglés" and ID_AFILIADO_ELCORTEINGLES:
                        url_sin_acortar_con_mi_afiliado = _con_afiliado(url_importada_sin_afiliado, ID_AFILIADO_ELCORTEINGLES)
                    elif fuente == "Miravia" and ID_AFILIADO_MIRAVIA:
                        url_sin_acortar_con_mi_afiliado = _con_afiliado(url_importada_sin_afiliado, ID_AFILIADO_MIRAVIA)
                    elif fuente == "Carrefour" and ID_AFILIADO_CARREFOUR:
                        url_sin_acortar_con_mi_afiliado = _con_afiliado(url_importada_sin_afiliado, ID_AFILIADO_CARREFOUR)
                    else:
                        url_sin_acortar_con_mi_afiliado = afiliados.con_mi_afiliado(url_importada_sin_afiliado)

                    url_oferta = acortar_url(url_sin_acortar_con_mi_afiliado)

                    # Enviado desde
                    tiendas_espana = [
                        "pccomponentes",
                        "aliexpress plaza",
                        "mediamarkt",
                        "amazon",
                        "fnac",
                        "phone house",
                        "powerplanet",
                    ]
                    enviado_desde = ""
                    if fuente.lower() in tiendas_espana or "Desde España" in item.get_text():
                        enviado_desde = "España"

                    enviado_desde_tg = ""
                    if enviado_desde == "España":
                        enviado_desde_tg = "🇪🇸 España"
                    elif enviado_desde == "Europa":
                        enviado_desde_tg = "🇪🇺 Europa"
                    elif enviado_desde == "China":
                        enviado_desde_tg = "🇨🇳 China"

                    if fuente not in fuentes_6_principales:
                        ver = "Global Version"
                    else:
                        ver = "Versión Global" if "Global" in item.get_text() or "Desde España" in item.get_text() else "N/A"

                    _cb = item.select_one("button.border-fluor-green, button.border-action-line")
                    cup = _cb.get_text(strip=True).replace("Código", "").strip() if _cb else "OFERTA PROMO"
                    if not re.fullmatch(r"[A-Za-z0-9_-]{3,20}", cup or ""):
                        cup = "OFERTA PROMO"

                    if _precio_imposible(nombre, p_act):
                        print(f"   ⏭️ {nombre} ({fuente}): precio imposible para un móvil ({p_act} €). No se importa.", flush=True)
                        _CLAVES_SOSPECHOSAS.add(f"{nombre}|{ram}|{rom}|{fuente}".lower())
                        motivos["precio sospechoso"] = motivos.get("precio sospechoso", 0) + 1
                        continue
                    try:
                        if float(p_reg) > 0 and float(p_act) < 0.35 * float(p_reg):
                            print(f"   ⏭️ {nombre} ({fuente}): precio sospechoso ({p_act} frente a {p_reg}). No se importa.", flush=True)
                            _CLAVES_SOSPECHOSAS.add(f"{nombre}|{ram}|{rom}|{fuente}".lower())
                            _kref = f"{nombre}|{ram}|{rom}".lower()
                            _REFS_SOSPECHOSAS[_kref] = max(_REFS_SOSPECHOSAS.get(_kref, 0.0), float(p_reg))
                            motivos["precio sospechoso"] = motivos.get("precio sospechoso", 0) + 1
                            continue
                    except ValueError:
                        pass

                    # --- LOGS DETALLADOS SOLICITADOS ---
                    print(f"Detectado {nombre}")
                    print(f"1) Nombre: {nombre}")
                    print(f"2) Memoria: {ram}")
                    print(f"3) Capacidad: {rom}")
                    print(f"4) Versión: {ver}")
                    print(f"5) Fuente: {fuente}")
                    print(f"6) Precio actual: {p_act}")
                    print(f"7) Precio original: {p_reg}")
                    print(f"8) Código de descuento: {cup}")
                    print(f"9) Version: {ver}")
                    print(f"10) URL Imagen: {img_src}")
                    print(f"11) Enlace Importado: {url_imp}")
                    print(f"12) Enlace Expandido: {url_exp}")
                    print(f"13) URL importada sin afiliado: {url_importada_sin_afiliado}")
                    print(f"14) URL sin acortar con mi afiliado: {url_sin_acortar_con_mi_afiliado}")
                    print(f"15) URL acortada con mi afiliado: {url_oferta}")
                    print(f"16) Enviado desde: {enviado_desde}")
                    print(f"17) Encolado para comparar con base de datos...")
                    print("-" * 60)
                    # -----------------------------------

                    clave = f"{nombre}|{ram}|{rom}|{fuente}".lower()
                    validos += 1
                    if clave not in productos_por_clave:
                        productos_por_clave[clave] = {
                            "nombre": nombre,
                            "p_act": p_act,
                            "p_reg": p_reg,
                            "ram": ram,
                            "rom": rom,
                            "ver": ver,
                            "fuente": fuente,
                            "cup": cup,
                            "url_exp": url_exp,
                            "url_imp": url_imp,
                            "url_importada_sin_afiliado": url_importada_sin_afiliado,
                            "url_sin_acortar_con_mi_afiliado": url_sin_acortar_con_mi_afiliado,
                            "url_oferta": url_oferta,
                            "imagen": img_src,
                            "enviado_desde": enviado_desde,
                            "enviado_desde_tg": enviado_desde_tg,
                            "paginas_origen": {label},
                        }
                    else:
                        # Si ya existía, agregamos origen adicional para trazabilidad.
                        productos_por_clave[clave].setdefault("paginas_origen", set()).add(label)
                        # Misma tienda y variante con dos precios (p. ej. con y sin cupón): se queda la más barata.
                        # Si ganase la primera que sale, el orden de la página cambia de un día a otro y el precio oscilaría.
                        try:
                            if float(p_act) < float(productos_por_clave[clave]["p_act"]) - 0.5:
                                _orig = productos_por_clave[clave]["paginas_origen"]
                                productos_por_clave[clave] = {
                                    "nombre": nombre, "p_act": p_act, "p_reg": p_reg, "ram": ram, "rom": rom, "ver": ver, "fuente": fuente,
                                    "cup": cup, "url_exp": url_exp, "url_imp": url_imp, "url_importada_sin_afiliado": url_importada_sin_afiliado,
                                    "url_sin_acortar_con_mi_afiliado": url_sin_acortar_con_mi_afiliado, "url_oferta": url_oferta,
                                    "imagen": img_src, "enviado_desde": enviado_desde, "enviado_desde_tg": enviado_desde_tg,
                                    "paginas_origen": _orig,
                                }
                        except (TypeError, ValueError):
                            pass

                except Exception as e:
                    k = f"error {type(e).__name__}: {str(e)[:70]}"
                    motivos[k] = motivos.get(k, 0) + 1
                    continue
            if items and validos == 0:
                print(f"⚠️ {len(items)} elementos 'ul.grid li' pero 0 productos válidos. Motivos: {motivos}")
                print(f"   Primer elemento (HTML): {str(items[0])[:700]}")
                if not items_json:
                    items_json = extraer_items_next_data(html_pagina)
                    print(f"   Intento __NEXT_DATA__: {len(items_json)} items")
            # Procesar items extraídos de __NEXT_DATA__ (cuando el HTML no trae el grid)
            for data in items_json:
                try:
                    raw_nombre = (data.get("raw_nombre") or "").strip()
                    if not raw_nombre:
                        continue
                    nombre = _normalizar_nombre(raw_nombre)

                    if any(k in nombre.upper() for k in ["TAB", "IPAD", "PAD"]):
                        continue
                    if es_excluido(nombre):
                        continue

                    img_src = (data.get("img_src") or "").strip()

                    specs_text = (data.get("specs_text") or "").strip()

                    # RAM/ROM: si vienen directas en JSON, usamos esas; si no, intentamos parsear como en HTML
                    ram_raw = (data.get("ram") or "").strip()
                    rom_raw = (data.get("rom") or "").strip()

                    if ram_raw and rom_raw:
                        ram_part = ram_raw.replace("GB", "").strip()
                        rom_part = rom_raw.replace("GB", "").strip()
                    else:
                        parts = specs_text.split("·")[0].replace("GB", "").split("/")
                        if len(parts) < 2:
                            continue
                        ram_part = parts[0].strip()
                        rom_part = parts[1].strip()

                    ram = ram_part if "TB" in ram_part.upper() else f"{ram_part} GB"
                    rom = rom_part if "TB" in rom_part.upper() else f"{rom_part} GB"

                    p_act = limpiar_precio(str(data.get("p_act") or ""))
                    p_reg = limpiar_precio(str(data.get("p_reg") or "")) or p_act
                    if not p_act:
                        continue

                    url_imp = (data.get("url_imp") or "").strip()
                    if not url_imp:
                        continue
                    url_exp = expandir_url(url_imp)

                    fuente = (data.get("fuente") or "").strip() or "Tienda"
                    fuente_norm = (fuente or "").strip().lower()
                    if fuente_norm in FUENTES_EXCLUIDAS:
                        continue
                    url_importada_sin_afiliado = url_exp

                    # Normalización de URL sin parámetros según fuente
                    if fuente == "MediaMarkt":
                        url_importada_sin_afiliado = url_exp.split("?")[0]
                    elif fuente == "AliExpress":
                        url_importada_sin_afiliado = (
                            url_exp.split(".html")[0] + ".html" if ".html" in url_exp else url_exp.split("?")[0]
                        )
                    elif fuente == "Fnac":
                        url_importada_sin_afiliado = _limpiar_fnac(url_exp)
                    elif fuente in ["PcComponentes", "Amazon", "Phone House", "El Corte Inglés", "Joom"]:
                        url_importada_sin_afiliado = url_exp.split("?")[0]
                    # Seguridad extra: Joom siempre sin query
                    if (fuente_norm == "joom") or ("joom.com/" in (url_exp or "")):
                        url_importada_sin_afiliado = (url_exp or "").split("?")[0]
                    else:
                        url_importada_sin_afiliado = url_exp.split("?")[0] if url_exp else url_exp

                    cup = "OFERTA PROMO"
                    ver = detectar_version(nombre, fuente)
                    enviado_desde = detectar_enviado_desde(fuente)
                    enviado_desde_tg = bandera_enviado_desde(enviado_desde)

                    # Construir URL con afiliado usando variables de entorno (mismo comportamiento que el parser HTML)
                    if fuente == "MediaMarkt" and ID_AFILIADO_MEDIAMARKT:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_MEDIAMARKT)
                    elif fuente == "AliExpress" and ID_AFILIADO_ALIEXPRESS:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_ALIEXPRESS)
                    elif fuente == "Fnac" and ID_AFILIADO_FNAC:
                        aff = ID_AFILIADO_FNAC
                        if url_importada_sin_afiliado.endswith("&") and aff.startswith("?"):
                            aff = aff[1:]
                        elif ("?" in url_importada_sin_afiliado) and aff.startswith("?") and (not url_importada_sin_afiliado.endswith("&")):
                            aff = "&" + aff[1:]
                        url_sin_acortar_con_mi_afiliado = f"{url_importada_sin_afiliado}{aff}"
                    elif fuente == "Amazon" and ID_AFILIADO_AMAZON:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_AMAZON)
                    elif fuente == "Phone House" and ID_AFILIADO_PHONE_HOUSE:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_PHONE_HOUSE)
                    elif fuente == "Xiaomi Store" and ID_AFILIADO_XIAOMI_STORE:
                        url_sin_acortar_con_mi_afiliado = _unir_aff(url_importada_sin_afiliado, ID_AFILIADO_XIAOMI_STORE)
                    elif fuente == "El Corte Inglés" and ID_AFILIADO_ELCORTEINGLES:
                        url_sin_acortar_con_mi_afiliado = _con_afiliado(url_importada_sin_afiliado, ID_AFILIADO_ELCORTEINGLES)
                    elif fuente == "Miravia" and ID_AFILIADO_MIRAVIA:
                        url_sin_acortar_con_mi_afiliado = _con_afiliado(url_importada_sin_afiliado, ID_AFILIADO_MIRAVIA)
                    elif fuente == "Carrefour" and ID_AFILIADO_CARREFOUR:
                        url_sin_acortar_con_mi_afiliado = _con_afiliado(url_importada_sin_afiliado, ID_AFILIADO_CARREFOUR)
                    else:
                        url_sin_acortar_con_mi_afiliado = afiliados.con_mi_afiliado(url_importada_sin_afiliado)

                    url_oferta = acortar_url(url_sin_acortar_con_mi_afiliado)

                    clave = f"{nombre}|{ram}|{rom}|{fuente}".lower()
                    if clave not in productos_por_clave:
                        productos_por_clave[clave] = {
                            "nombre": nombre,
                            "p_act": p_act,
                            "p_reg": p_reg,
                            "ram": ram,
                            "rom": rom,
                            "ver": ver,
                            "fuente": fuente,
                            "cup": cup,
                            "url_exp": url_exp,
                            "url_imp": url_imp,
                            "url_importada_sin_afiliado": url_importada_sin_afiliado,
                            "url_sin_acortar_con_mi_afiliado": url_sin_acortar_con_mi_afiliado,
                            "url_oferta": url_oferta,
                            "imagen": img_src,
                            "enviado_desde": enviado_desde,
                            "enviado_desde_tg": enviado_desde_tg,
                        }
                except Exception:
                    continue


        except Exception as e:
            print(f"❌ ERROR escaneando listado '{url_listado}': {e}")
            continue

    try:
        for _u, _v in (_modelos_de_marcas().items() if not SOLO_TELEFONOS else []):
            modelos_fichas.setdefault(_u, _v)
    except Exception as e:
        print(f"⚠️ No se pudieron leer las páginas de marca: {type(e).__name__}: {str(e)[:120]}", flush=True)
    try:
        _anadir_ofertas_de_fichas(productos_por_clave, modelos_fichas)
    except Exception as e:
        print(f"⚠️ No se pudieron añadir ofertas desde las fichas: {type(e).__name__}: {str(e)[:120]}", flush=True)
    _cerrar_navegador()
    productos_lista = _agrupar_ofertas_por_variante(productos_por_clave.values())
    print(f"📦 Agrupación por modelo y variante: {len(productos_por_clave)} ofertas de tienda -> {len(productos_lista)} productos únicos", flush=True)
    for _g in productos_lista:
        _tiendas_str = ", ".join(f"{o['tienda']} ({o['precio']} €)" for o in _g["ofertas_tiendas"])
        print(f"   • {_g['nombre']} {_g['ram']}/{_g['rom']} -> Desde {_g['p_act']} € [{len(_g['ofertas_tiendas'])} tiendas: {_tiendas_str}]", flush=True)

    return productos_lista

def _precio_num(v):
    try:
        return float(str(v).replace(",", "."))
    except (TypeError, ValueError):
        return float("inf")

def _construir_oferta_dict(o):
    p_act = str(o.get("p_act") or "")
    p_reg = str(o.get("p_reg") or p_act)
    if _precio_num(p_reg) < _precio_num(p_act):
        p_reg = p_act
    return {
        "tienda": str(o.get("fuente") or "").strip(),
        "precio": p_act,
        "precio_anterior": p_reg,
        "cupon": str(o.get("cup") or "OFERTA PROMO"),
        "url_oferta": str(o.get("url_oferta") or ""),
        "url_venta_larga": str(o.get("url_sin_acortar_con_mi_afiliado") or ""),
        "enlace_importado": str(o.get("url_imp") or ""),
        "url_limpia": str(o.get("url_importada_sin_afiliado") or ""),
        "enviado_desde": str(o.get("enviado_desde") or ""),
        "version": str(o.get("ver") or ""),
    }

def _serializar_ofertas(ofertas):
    return json.dumps(ofertas, ensure_ascii=False, separators=(",", ":"))

def _tiendas_ofertas_str(ofertas):
    nombres = []
    for o in ofertas:
        t = str(o.get("tienda") or "").strip()
        if t and t not in nombres:
            nombres.append(t)
    return ("|" + "|".join(nombres) + "|") if nombres else ""

def _parsear_ofertas_meta(raw):
    if not raw:
        return []
    try:
        data = json.loads(raw)
        return data if isinstance(data, list) else []
    except Exception:
        return []

def _estabilizar_enlaces_ofertas(ofertas_nuevas, prev_json):
    """Reutiliza el enlace acortado previo cuando url_venta_larga no ha cambiado.
    Evita que is.gd devuelva un slug distinto cada día y dispare PUT innecesarios."""
    prev_short = {}
    for item in _parsear_ofertas_meta(prev_json):
        if not isinstance(item, dict):
            continue
        larga = str(item.get("url_venta_larga") or "").strip()
        corta = str(item.get("url_oferta") or item.get("url_venta") or "").strip()
        if larga and corta and (corta.startswith("https://is.gd/") or corta.startswith("https://www.amazon.")):
            prev_short[larga] = corta
    estables = []
    for item in ofertas_nuevas:
        copia = dict(item)
        larga = str(copia.get("url_venta_larga") or "").strip()
        if larga and larga in prev_short:
            copia["url_oferta"] = prev_short[larga]
        estables.append(copia)
    return estables, _serializar_ofertas(estables)

def _es_amazon_fuente(fuente):
    return (fuente or "").strip().lower() == "amazon"

# 0 = incluir Amazon en el orden normal de precios (mostrar precio de Amazon en tarjeta y tabla)
# 1 = relegar Amazon al final y usar el precio más barato no-Amazon como precio de tarjeta
OCULTAR_PRECIO_AMAZON = os.environ.get("COMPRAS_OCULTAR_PRECIO_AMAZON", "0").strip() == "1"

def _agrupar_ofertas_por_variante(lista_por_tienda):
    """Agrupa las ofertas por (modelo + memoria + capacidad), sin la tienda en la clave.
    Devuelve un producto por grupo con precio_actual igual a la oferta más barata
    (si COMPRAS_OCULTAR_PRECIO_AMAZON=1, prioriza tiendas no-Amazon para la tarjeta)
    y la lista ordenada de tiendas en 'ofertas_tiendas'."""
    grupos = {}
    for p in lista_por_tienda:
        k = (clave_nombre(p.get("nombre", "")), str(p.get("ram", "")).strip().lower(), str(p.get("rom", "")).strip().lower())
        grupos.setdefault(k, []).append(p)

    productos_lista = []
    for _, items in grupos.items():
        # Una oferta por tienda dentro de la variante: si se repitiera, se queda la más barata.
        por_tienda = {}
        for o in items:
            tk = _tienda_clave(o.get("fuente", ""))
            if tk not in por_tienda or _precio_num(o.get("p_act")) < _precio_num(por_tienda[tk].get("p_act")):
                por_tienda[tk] = o

        ofertas_ord = sorted(
            por_tienda.values(),
            key=lambda x: (
                1 if (OCULTAR_PRECIO_AMAZON and _es_amazon_fuente(x.get("fuente"))) else 0,
                _precio_num(x.get("p_act")),
                str(x.get("fuente", "")).lower(),
            )
        )
        if not ofertas_ord:
            continue

        mejor = dict(ofertas_ord[0])
        if _precio_num(mejor.get("p_reg")) < _precio_num(mejor.get("p_act")):
            mejor["p_reg"] = mejor["p_act"]

        if not mejor.get("imagen"):
            mejor["imagen"] = next((o.get("imagen") for o in ofertas_ord if o.get("imagen")), "")

        paginas_set = set()
        for o in ofertas_ord:
            pg = o.get("paginas_origen")
            if isinstance(pg, set):
                paginas_set.update(pg)
            elif isinstance(pg, str) and pg:
                paginas_set.update(x.strip() for x in pg.split(",") if x.strip())
        mejor["paginas_origen"] = ",".join(sorted(paginas_set))

        ofertas_tiendas = [_construir_oferta_dict(o) for o in ofertas_ord]
        mejor["ofertas_tiendas"] = ofertas_tiendas
        mejor["ofertas_tiendas_json"] = _serializar_ofertas(ofertas_tiendas)
        mejor["tiendas_ofertas"] = _tiendas_ofertas_str(ofertas_tiendas)
        mejor["num_tiendas"] = len(ofertas_tiendas)
        productos_lista.append(mejor)

    return productos_lista

def _gb(v):
    m = re.search(r"(\d+(?:[.,]\d+)?)\s*(TB|GB)?", str(v or ""), re.I)
    if not m:
        return ""
    n = float(m.group(1).replace(",", "."))
    return str(int(n * (1024 if (m.group(2) or "").upper() == "TB" else 1)))

def _nombre_clave(n):
    n = (n or "").lower()
    n = re.sub(r"^xiaomi (?=redmi|poco)", "", n)
    n = clave_nombre(n)
    return re.sub(r"[^a-z0-9]+", "", n)

def _tienda_clave(f):
    f = (f or "").lower()
    return "aliexpress" if "aliexpress" in f else re.sub(r"[^a-z0-9]+", "", f)

# --- FASE 2: SINCRONIZACIÓN ---
def sincronizar(remotos):
    print("\n--- FASE 2: Sincronizando con WooCommerce ---")
    cache_categorias = obtener_todas_las_categorias()
    locales_wc = _wc_get_paginas("products", {"status": "any"})
    if cache_categorias is None or locales_wc is None:
        print("❌ No se pudo leer la web (categorías o productos). No se crea, actualiza ni retira nada en esta ejecución.", flush=True)
        return

    # El precio anterior nunca puede ser menor que el actual
    for _r in remotos:
        try:
            if float(_r['p_reg']) < float(_r['p_act']):
                _r['p_reg'] = _r['p_act']
        except Exception:
            pass

    propios_en_wc = []
    for p in locales_wc:
        meta = {m.get('key'): m.get('value') for m in (p.get('meta_data') or []) if isinstance(m, dict)}
        imp = _norm_import_id(str(meta.get('importado_de', '') or ''))
        if imp == ID_IMPORTACION_NORM:
            propios_en_wc.append(p)

    # Productos de OTROS orígenes (china, Telegram, tradin...): misma variante y misma tienda = no se duplica.
    # Distinta tienda sí se crea: hay una tarjeta por tienda.
    otros_idx = {}
    for p in locales_wc:
        meta_o = {m.get('key'): m.get('value') for m in (p.get('meta_data') or []) if isinstance(m, dict)}
        if _norm_import_id(str(meta_o.get('importado_de', '') or '')) == ID_IMPORTACION_NORM:
            continue
        k = (_nombre_clave(str(p.get('name', ''))), _gb(meta_o.get('memoria')), _gb(meta_o.get('capacidad')), _tienda_clave(str(meta_o.get('fuente', ''))))
        otros_idx.setdefault(k, (p['id'], str(meta_o.get('importado_de', ''))))

    for _r in remotos:
        _ic = url_imagen_carpeta(_r['nombre'])
        if _ic:
            _r['imagen'] = _ic
            _r['imagen_carpeta'] = _ic

    _n_remotos_inicial = len(remotos)
    _obsoletos_pend = []
    for local in propios_en_wc:
        meta = {m['key']: str(m['value']) for m in local.get('meta_data', [])}
        
        match_remoto = next((r for r in remotos if clave_nombre(r['nombre']) == clave_nombre(local['name']) and 
                             str(r['ram']).lower() == str(meta.get('memoria', '')).lower() and 
                             str(r['rom']).lower() == str(meta.get('capacidad', '')).lower()), None)
        
        if match_remoto:
            cambios = []
            update_data = {"meta_data": []}
            ofertas_estables, ofertas_json = _estabilizar_enlaces_ofertas(
                match_remoto.get('ofertas_tiendas') or [], meta.get('ofertas_tiendas', '')
            )
            if ofertas_estables and ofertas_estables[0].get('url_oferta'):
                match_remoto['url_oferta'] = ofertas_estables[0]['url_oferta']

            if _unescape(str(local.get('name', ''))) != match_remoto['nombre']:
                cambios.append(f"nombre ({local.get('name')} -> {match_remoto['nombre']})")
                update_data["name"] = match_remoto['nombre']
                try:
                    _cp, _ch, _ = resolver_jerarquia(match_remoto['nombre'], cache_categorias)
                    update_data["categories"] = [{"id": _cp}, {"id": _ch}]
                    cambios.append("categoría")
                except Exception as e:
                    print(f"   ⚠️ {match_remoto['nombre']}: no se pudo cambiar de categoría ({e}).", flush=True)
            _ic = match_remoto.get('imagen_carpeta')
            if _ic and meta.get('imagen_carpeta', '') != _ic:
                cambios.append("foto (carpeta)")
                update_data["images"] = [{"src": _ic}]
                update_data["meta_data"].append({"key": "imagen_carpeta", "value": _ic})
                update_data["meta_data"].append({"key": "foto_origen", "value": "carpeta"})
            
            if (not _ic) and (not local.get('images')) and match_remoto.get('imagen'):
                cambios.append("foto (faltaba)")
                update_data["images"] = [{"src": match_remoto['imagen']}]
            if str(meta.get('omv_sin_foto', '')) == '1' and local.get('status') == 'draft' and ("images" in update_data or local.get('images')):
                cambios.append("ya tiene foto: se publica")
                update_data["status"] = "publish"
                update_data["meta_data"].append({"key": "omv_sin_foto", "value": "0"})

            try:
                if float(match_remoto['p_act']) != float(meta.get('precio_actual', 0)):
                    cambios.append(f"precio_actual ({meta.get('precio_actual')} -> {match_remoto['p_act']})")
                    update_data["sale_price"] = str(match_remoto['p_act'])
                    update_data["meta_data"].append({"key": "precio_actual", "value": str(match_remoto['p_act'])})
            except Exception:
                pass
            
            try:
                if float(match_remoto['p_reg']) != float(meta.get('precio_original', 0)):
                    cambios.append(f"precio_original ({meta.get('precio_original')} -> {match_remoto['p_reg']})")
                    update_data["regular_price"] = str(match_remoto['p_reg'])
                    update_data["meta_data"].append({"key": "precio_original", "value": str(match_remoto['p_reg'])})
            except Exception:
                pass

            if str(match_remoto.get('fuente') or '') != meta.get('fuente', ''):
                cambios.append(f"fuente ({meta.get('fuente')} -> {match_remoto['fuente']})")
                update_data["meta_data"].append({"key": "fuente", "value": str(match_remoto['fuente'])})

            if str(match_remoto.get('ver') or '') and str(match_remoto.get('ver')) != meta.get('version', ''):
                cambios.append(f"version ({meta.get('version')} -> {match_remoto['ver']})")
                update_data["meta_data"].append({"key": "version", "value": str(match_remoto['ver'])})

            _enl = False
            for _campo in ("url_importada_sin_afiliado", "url_sin_acortar_con_mi_afiliado"):
                _nuevo = str(match_remoto.get(_campo) or "")
                if _nuevo and _nuevo != meta.get(_campo, ""):
                    cambios.append(f"enlace ({_campo})")
                    update_data["meta_data"].append({"key": _campo, "value": _nuevo})
                    _enl = True
            # Enlace de compra guardado sin acortar (o roto): se vuelve a escribir el acortado correcto
            _of_nuevo = str(match_remoto.get('url_oferta') or "")
            if (not _enl and _of_nuevo.startswith("https://www.amazon.")
                    and str(meta.get('url_oferta', '')) != _of_nuevo):
                cambios.append("enlace de compra (Amazon directo, sin acortador)")
                _enl = True
            if (not _enl and _of_nuevo.startswith("https://is.gd/")
                    and str(meta.get('url_oferta', '')) != _of_nuevo
                    and not str(meta.get('url_oferta', '')).startswith("https://is.gd/")):
                cambios.append("enlace de compra (se acorta)")
                _enl = True
            if _enl:
                update_data["meta_data"].append({"key": "url_oferta", "value": match_remoto['url_oferta']})
                update_data["meta_data"].append({"key": "url_oferta_sin_acortar", "value": match_remoto['url_exp']})
                update_data["meta_data"].append({"key": "enlace_de_compra_importado", "value": match_remoto['url_imp']})

            _cup = str(match_remoto.get('cup') or "")
            if _cup and _cup != meta.get('codigo_de_descuento', ''):
                cambios.append(f"codigo_de_descuento ({meta.get('codigo_de_descuento')} -> {_cup})")
                update_data["meta_data"].append({"key": "codigo_de_descuento", "value": _cup})
            _env = str(match_remoto.get('enviado_desde') or "")
            if _env and _env != meta.get('enviado_desde', ''):
                cambios.append(f"enviado_desde ({meta.get('enviado_desde')} -> {_env})")
                update_data["meta_data"].append({"key": "enviado_desde", "value": _env})

            if str(meta.get('ausente_runs', '0') or '0') not in ('0', ''):
                cambios.append("vuelve a aparecer")
                update_data["meta_data"].append({"key": "ausente_runs", "value": "0"})

            if match_remoto['enviado_desde_tg'] != meta.get('enviado_desde_tg'):
                cambios.append(f"enviado_desde_tg ({meta.get('enviado_desde_tg')} -> {match_remoto['enviado_desde_tg']})")
                update_data["meta_data"].append({"key": "enviado_desde_tg", "value": match_remoto['enviado_desde_tg']})

            if ofertas_json != meta.get('ofertas_tiendas', ''):
                _prev_n = len(_parsear_ofertas_meta(meta.get('ofertas_tiendas', '')))
                _new_n = len(ofertas_estables)
                if _prev_n != _new_n:
                    cambios.append(f"ofertas_tiendas ({_prev_n} -> {_new_n} tiendas)")
                else:
                    cambios.append(f"ofertas_tiendas ({_new_n} tiendas actualizadas)")
                update_data["meta_data"].append({"key": "ofertas_tiendas", "value": ofertas_json})
                update_data["meta_data"].append({"key": "tiendas_ofertas", "value": _tiendas_ofertas_str(ofertas_estables)})
                update_data["meta_data"].append({"key": "num_tiendas", "value": str(_new_n)})
            
            if cambios:
                wcapi.put(f"products/{local['id']}", update_data)
                summary_actualizados.append({"nombre": local['name'], "id": local['id'], "cambios": cambios})
                print(f"🔄 ACTUALIZADO -> {local['name']} (ID: {local['id']})")
            else:
                summary_ignorados.append({"nombre": local['name'], "id": local['id']})
            
            remotos.remove(match_remoto)
        elif clave_nombre(local['name']) in _FICHAS_FALLIDAS:
            # La ficha de este modelo no se pudo leer hoy: no sabemos si sus ofertas siguen, no se toca.
            summary_ignorados.append({"nombre": local['name'], "id": local['id']})
        else:
            _obsoletos_pend.append(local)

    # Obsoletos: se retiran solo si la lectura de hoy es fiable (evita vaciar la web si la página falla).
    if _obsoletos_pend:
        _n = len(_obsoletos_pend)
        if _n_remotos_inicial == 0:
            print(f"\n🧹 Obsoletos: {_n} sin aparecer, pero hoy no se ha leído ningún producto. No se retira nada.", flush=True)
        elif _n >= 10 and _n > 0.4 * max(len(propios_en_wc), 1):
            print(f"\n🧹 Obsoletos: {_n} de {len(propios_en_wc)} sin aparecer; la lectura de hoy parece incompleta. No se retira nada.", flush=True)
        else:
            for local in _obsoletos_pend:
                try:
                    _m = {m.get('key'): str(m.get('value')) for m in local.get('meta_data', []) if isinstance(m, dict)}
                    try:
                        _aus = int(_m.get('ausente_runs') or 0) + 1
                    except ValueError:
                        _aus = 1
                    _pref_var = f"{local['name']}|{_m.get('memoria','')}|{_m.get('capacidad','')}|".lower()
                    if any(k.startswith(_pref_var) for k in _CLAVES_SOSPECHOSAS):
                        _aus = OBSOLETO_TRAS_AUSENCIAS        # precio absurdo: no se espera un día más
                        print(f"   🚫 Hoy llega con un precio sospechoso: se retira ya -> {local['name']} (ID: {local['id']})")
                    if _aus < OBSOLETO_TRAS_AUSENCIAS:
                        wcapi.put(f"products/{local['id']}", {"meta_data": [{"key": "ausente_runs", "value": str(_aus)}]})
                        print(f"⏳ Hoy no aparece ({_aus}/{OBSOLETO_TRAS_AUSENCIAS}); se retirará si mañana tampoco -> {local['name']} (ID: {local['id']})")
                        summary_ignorados.append({"nombre": local['name'], "id": local['id']})
                        continue
                    wcapi.delete(f"products/{local['id']}", params={"force": False})  # a la papelera (recuperable)
                    summary_eliminados.append({"nombre": local['name'], "id": local['id']})
                    print(f"🗑️ RETIRADO (obsoleto, a la papelera) -> {local['name']} (ID: {local['id']})")
                except Exception as e:
                    print(f"   ⚠️ No se pudo retirar ID {local['id']}: {type(e).__name__}", flush=True)

    for p in remotos:
        _ofertas_p = p.get('ofertas_tiendas') or []
        if len(_ofertas_p) <= 1:
            _k = (_nombre_clave(p['nombre']), _gb(p['ram']), _gb(p['rom']), _tienda_clave(p['fuente']))
            if _k in otros_idx:
                _id_o, _org_o = otros_idx[_k]
                print(f"    ⏭️ {p['nombre']} {p['ram']}/{p['rom']} en {p['fuente']} ya existe en la web ({_org_o}, ID: {_id_o}). No se duplica.", flush=True)
                summary_ignorados.append({"nombre": p['nombre'], "id": _id_o})
                continue
        try:
            id_cat_padre, id_cat_hijo, _ = resolver_jerarquia(p['nombre'], cache_categorias)
        except Exception as e:
            print(f"   ⚠️ {p['nombre']} ({p['fuente']}): {e}. Se intentará en la próxima ejecución.", flush=True)
            continue
        data = {
            "name": p['nombre'], "type": "simple", "status": "publish" if p['imagen'] else "draft", "regular_price": str(p['p_reg']), "sale_price": str(p['p_act']),
            "categories": [{"id": id_cat_padre}, {"id": id_cat_hijo}] if id_cat_hijo else [{"id": id_cat_padre}],
            "images": [{"src": p['imagen']}] if p['imagen'] else [],
            "meta_data": [
                {"key": "importado_de", "value": ID_IMPORTACION_NORM},
                {"key": "_odm_nombre_original", "value": nombre_original(p['nombre'])},
                {"key": "memoria", "value": p['ram']},
                {"key": "capacidad", "value": p['rom']},
                {"key": "version", "value": p['ver']},
                {"key": "fuente", "value": p['fuente']},
                {"key": "precio_actual", "value": str(p['p_act'])},
                {"key": "precio_original", "value": str(p['p_reg'])},
                {"key": "codigo_de_descuento", "value": p['cup']},
                {"key": "enlace_de_compra_importado", "value": p['url_imp']},
                {"key": "url_oferta_sin_acortar", "value": p['url_exp']},
                {"key": "url_importada_sin_afiliado", "value": p['url_importada_sin_afiliado']},
                {"key": "url_sin_acortar_con_mi_afiliado", "value": p['url_sin_acortar_con_mi_afiliado']},
                {"key": "url_oferta", "value": p['url_oferta']},
                {"key": "enviado_desde", "value": p['enviado_desde']},
                {"key": "enviado_desde_tg", "value": p['enviado_desde_tg']},
                {"key": "ofertas_tiendas", "value": p.get('ofertas_tiendas_json', '[]')},
                {"key": "tiendas_ofertas", "value": p.get('tiendas_ofertas', '')},
                {"key": "num_tiendas", "value": str(len(_ofertas_p))}
            ]
        }
        if not p['imagen']:
            data["meta_data"].append({"key": "omv_sin_foto", "value": "1"})
            print(f"    📷 {p['nombre']} ({p['fuente']}): sin imagen, se crea en borrador y se avisa por correo.", flush=True)

        intentos = 0
        max_intentos = 10
        creado = False
        
        while intentos < max_intentos and not creado:
            intentos += 1
            print(f"    ⏳ Intentando crear {p['nombre']} (Intento {intentos}/{max_intentos})...", flush=True)
            try:
                res = wcapi.post("products", data)
                if res.status_code in [200, 201]:
                    prod_res = res.json()
                    new_id = prod_res['id']
                    product_url = prod_res.get('permalink')

                    # Acortar URL del post en la web propia si existe
                    url_post_acortada = acortar_url(product_url) if product_url else ""
                    if url_post_acortada:
                        wcapi.put(f"products/{new_id}", {
                            "meta_data": [{"key": "url_post_acortada", "value": url_post_acortada}]
                        })

                    summary_creados.append({"nombre": p['nombre'], "id": new_id})
                    print(f"✅ CREADO -> {p['nombre']} (ID: {new_id})")
                    creado = True
                else:
                    print(f"⚠️ Error {res.status_code} al crear {p['nombre']} ({p['fuente']}): {res.text[:160]}", flush=True)
                    if 400 <= res.status_code < 500 and res.status_code != 429:
                        # Error de datos (p. ej. foto que no se descarga): reintentar una hora no lo arregla
                        if data.get("images") and re.search(r"imag|image|upload|download", res.text, re.I):
                            print(f"   📷 La imagen de {p['nombre']} no se pudo descargar: se crea en borrador sin ella.", flush=True)
                            data["images"] = []
                            data["status"] = "draft"
                            data["meta_data"].append({"key": "omv_sin_foto", "value": "1"})
                            continue
                        if intentos >= 3:
                            print(f"   ⏭️ Se deja para la próxima ejecución: {p['nombre']} ({p['fuente']}).", flush=True)
                            break
                        time.sleep(5)
                        continue
            except Exception as e:
                print(f"❌ Excepción durante la creación ({type(e).__name__}). Reintentando...", flush=True)
            
            time.sleep(2 if creado else 60)

    hoy_fmt = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"\n============================================================")
    print(f"📋 RESUMEN DE EJECUCIÓN ({hoy_fmt})")
    print(f"============================================================")
    print(f"\na) ARTICULOS CREADOS: {len(summary_creados)}")
    for item in summary_creados:
        print(f"- {item['nombre']} (ID: {item['id']})")
    print(f"\nb) ARTICULOS ELIMINADOS (OBSOLETOS): {len(summary_eliminados)}")
    for item in summary_eliminados:
        print(f"- {item['nombre']} (ID: {item['id']})")
    print(f"\nc) ARTICULOS ACTUALIZADOS: {len(summary_actualizados)}")
    for item in summary_actualizados:
        print(f"- {item['nombre']} (ID: {item['id']}): {', '.join(item['cambios'])}")
    print(f"\nd) ARTICULOS IGNORADOS (SIN CAMBIOS): {len(summary_ignorados)}")
    for item in summary_ignorados:
        print(f"- {item['nombre']} (ID: {item['id']})")
    print(f"============================================================")
    
def main():
    remotos = obtener_datos_remotos()
    if remotos:
        sincronizar(remotos)
    else:
        print("No se han obtenido productos remotos.")

if __name__ == "__main__":
    main()
