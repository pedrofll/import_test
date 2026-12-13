import os
from imagenes_carpeta import url_imagen_carpeta
from nombres import quitar_5g, clave_nombre, nombre_original, es_excluido
import time
import re
import requests
import urllib.parse
import traceback
from datetime import datetime, timedelta
from bs4 import BeautifulSoup
from woocommerce import API

# ============================================================
#   CONFIGURACIÓN ROBUSTA (BASE_URL, URLS_PAGINAS, IMPORTACIÓN)
# ============================================================

# 1) Intentar leer lista completa desde TSZ_URLS (secreto opcional)
#    Formato: url1,url2,url3
tsz_urls_raw = os.environ.get("TSZ_URLS", "").strip()

if tsz_urls_raw:
    # Si TSZ_URLS existe, se usa directamente
    URLS_PAGINAS = [u.strip() for u in tsz_urls_raw.split(",") if u.strip()]

    # BASE_URL derivado automáticamente de la primera URL
    # Ejemplo: https://tradingshenzhen.com/en/new → https://tradingshenzhen.com
    primera = URLS_PAGINAS[0]
    BASE_URL = primera.split("/en/")[0].rstrip("/")

else:
    # 2) Fallback: usar dominio base desde secreto SOURCE_URL_TRADINGSENZHEN
    BASE_URL = os.environ["SOURCE_URL_TRADINGSENZHEN"].rstrip("/")

    URLS_PAGINAS = [
        f"{BASE_URL}/en/new",
        f"{BASE_URL}/en/new?page=2",
        f"{BASE_URL}/en/new?page=3",
        f"{BASE_URL}/en/new?page=4",
        f"{BASE_URL}/en/new?page=5",
        f"{BASE_URL}/en/deal",
        f"{BASE_URL}/en/deal?page=2",
        f"{BASE_URL}/en/deal?page=3",
        f"{BASE_URL}/en/deal?page=4",
        f"{BASE_URL}/en/deal?page=5",
        f"{BASE_URL}/en/eu-warehouse"
    ]

# 3) Identificador de importación (oculto)
ID_IMPORTACION = f"{BASE_URL}/"

# 4) Afiliado oculto
ID_AFILIADO_TRADINGSENZHEN = os.environ.get("AFF_TRADINGSENZHEN", "")

# 5) WooCommerce API
wcapi = API(
    url=os.environ["WP_URL"],
    consumer_key=os.environ["WP_KEY"],
    consumer_secret=os.environ["WP_SECRET"],
    version="wc/v3",
    timeout=60
)

summary_creados, summary_eliminados, summary_actualizados = [], [], []
summary_ignorados, summary_sin_stock_nuevos, summary_fallidos = [], [], []

def acortar_url(url_larga):
    if str(url_larga).lower().startswith(("https://www.amazon.", "https://amazon.", "http://www.amazon.", "http://amazon.")):
        return url_larga     # Amazon no admite acortadores de terceros: enlace directo con el tag
    try:
        url_encoded = urllib.parse.quote(url_larga)
        r = requests.get(f"https://is.gd/create.php?format=simple&url={url_encoded}", timeout=10)
        texto = r.text.strip() if r.status_code == 200 else ""
        if texto and texto.lower().startswith(("http://", "https://")):
            return texto
        return url_larga
    except:
        return url_larga


def normalizar_url_clave(url):
    url = (url or '').strip()
    if not url:
        return ''
    url = url.split('?')[0].rstrip('/')
    return url.lower()


def construir_clave_combo(producto):
    return "combo::{nombre}|{memoria}|{capacidad}|{version}|{envio}".format(
        nombre=clave_nombre(producto.get('nombre', '')),
        memoria=(producto.get('memoria', '') or '').strip().lower(),
        capacidad=(producto.get('capacidad', '') or '').strip().lower(),
        version=(producto.get('version', '') or '').strip().lower(),
        envio=(producto.get('enviado_desde', '') or '').strip().lower(),
    )


def construir_clave_url(producto):
    url_key = normalizar_url_clave(producto.get('url_imp', ''))
    return f"url::{url_key}" if url_key else ''


def construir_clave_producto(producto):
    combo_key = construir_clave_combo(producto)
    url_key = construir_clave_url(producto)
    return f"{combo_key}|{url_key}" if url_key else combo_key


def detectar_enviado_desde(titulo_completo):
    titulo_up = (titulo_completo or '').upper()
    if "EU WAREHOUSE" in titulo_up or "EU VERSION" in titulo_up:
        return "Europa"
    return "China"


def _version_base(nombre, titulo_completo='', enviado_desde=''):
    primera = nombre.split(' ')[0].capitalize()
    titulo_up = (titulo_completo or '').upper()
    enviado_norm = (enviado_desde or '').strip().lower()

    if primera == "Oneplus":
        if "EU WAREHOUSE" in titulo_up:
            return "Color OS"
        if "GLOBAL/EU VERSION" in titulo_up or "EU VERSION" in titulo_up:
            return "OxygenOS"
        if enviado_norm == "china":
            return "Color OS"
        return "Color OS"

    mapping = {
        "Xiaomi": "CN (EN/CHN)", "Redmi": "CN (EN/CHN)", "Realme": "CN (EN/CHN)",
        "Honor": "Multiidioma", "Oppo": "ColorOS Multiidioma",
        "Vivo": "OriginOS", "Nubia": "Nebula AIOS", "Motorola": "Original (EN/CHN)"
    }
    return mapping.get(primera, "Global Version")


def obtener_version(nombre, titulo_completo='', enviado_desde=''):
    base = _version_base(nombre, titulo_completo, enviado_desde)
    if "HK VERSION" in (titulo_completo or '').upper():
        return f"{base} · Global HK"
    return base

# --- GESTIÓN DE CATEGORÍAS ---
def obtener_todas_las_categorias():
    categorias = []
    page = 1
    while True:
        try:
            res = wcapi.get("products/categories", params={"per_page": 100, "page": page}).json()
            if not res or "message" in res or len(res) == 0:
                break
            categorias.extend(res)
            page += 1
        except:
            break
    return categorias

def imagen_categoria_id(cache_categorias, cat_id):
    """ID del adjunto de la imagen de la categoría (0 si no tiene). Usar el ID evita descargar una copia nueva."""
    for c in cache_categorias:
        if c.get("id") == cat_id:
            try:
                return int((c.get("image") or {}).get("id") or 0)
            except Exception:
                return 0
    return 0

def imagenes_producto(cache_categorias, id_hijo, img_url, img_carpeta=""):
    """Lista 'images' para WooCommerce: carpeta > imagen de la categoría (por ID) > URL de la tienda."""
    if img_carpeta:
        return [{"src": img_carpeta}]
    _id = imagen_categoria_id(cache_categorias, id_hijo) if id_hijo else 0
    if _id:
        return [{"id": _id}]
    if img_url:
        return [{"src": img_url}]
    return []

def resolver_jerarquia(nombre_completo, cache_categorias):
    palabras = nombre_completo.split()
    nombre_padre = palabras[0]
    nombre_hijo = nombre_completo
    id_cat_padre = None
    id_cat_hijo = None

    for cat in cache_categorias:
        if cat['name'].lower() == nombre_padre.lower() and cat['parent'] == 0:
            id_cat_padre = cat['id']
            break
    if not id_cat_padre:
        res = wcapi.post("products/categories", {"name": nombre_padre}).json()
        id_cat_padre = res.get('id')
        cache_categorias.append(res)

    for cat in cache_categorias:
        if cat['name'].lower() == nombre_hijo.lower() and cat['parent'] == id_cat_padre:
            id_cat_hijo = cat['id']
            break
    if not id_cat_hijo:
        res = wcapi.post("products/categories", {"name": nombre_hijo, "parent": id_cat_padre}).json()
        id_cat_hijo = res.get('id')
        cache_categorias.append(res)
    
    return id_cat_padre, id_cat_hijo

# --- FASE 1: SCRAPING ---
def _diagnostico_respuesta(r, soup, n_items):
    """Pistas sobre qué devuelve la tienda (sin imprimir direcciones ni secretos)."""
    try:
        titulo = soup.title.get_text(strip=True)[:80] if soup.title else ""
        print(f"   🔎 HTTP {r.status_code} · {len(r.text)} bytes · server={r.headers.get('server','?')} · título='{titulo}' · div.product_desc={n_items}", flush=True)
        for sel in ["article.product-miniature", "div.product-miniature", "h3[itemprop=name]", "h3.product-title", ".product-title", "div.thumbnail-container", "div.product_desc", "[itemprop=name]"]:
            print(f"   🔎 {sel}: {len(soup.select(sel))}", flush=True)
        if n_items == 0:
            bloqueo = any(k in r.text.lower() for k in ["cloudflare", "captcha", "just a moment", "access denied", "enable javascript"])
            print(f"   🔎 posible bloqueo/JS: {bloqueo}", flush=True)
            h = soup.select_one("article, .product-miniature, h3 a, h2 a")
            if h is not None:
                import re as _re
                frag = _re.sub(r'(href|src|data-[a-z-]+)="[^"]*"', r'\1="…"', str(h))[:600]
                print("   🔎 FRAGMENTO:", frag, flush=True)
            else:
                print("   🔎 TEXTO:", soup.get_text(" ", strip=True)[:300], flush=True)
    except Exception as e:
        print(f"   🔎 diagnóstico falló: {type(e).__name__}", flush=True)


_DRIVER = None

import atexit
def _cerrar_navegador():
    try:
        if _DRIVER is not None:
            _DRIVER.quit()
    except Exception:
        pass
atexit.register(_cerrar_navegador)

def _bloqueado(status, texto):
    t = (texto or "")[:3000].lower()
    return status in (403, 429, 503) or "just a moment" in t or "enable javascript and cookies" in t

def _navegador():
    global _DRIVER
    if _DRIVER is None:
        from selenium import webdriver
        from selenium.webdriver.chrome.options import Options
        opts = Options()
        for a in ("--headless=new", "--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu",
                  "--window-size=1400,1000", "--lang=es-ES",
                  "--disable-blink-features=AutomationControlled"):
            opts.add_argument(a)
        opts.add_argument("--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
        _DRIVER = webdriver.Chrome(options=opts)
        _DRIVER.set_page_load_timeout(60)
    return _DRIVER

_EUR = None  # None = sin comprobar, True = la tienda muestra euros, False = no se pudo fijar

def _precio_en_euros(html):
    try:
        el = BeautifulSoup(html, 'html.parser').select_one("article.product-miniature .price, .product-price-and-shipping .price, .current-price .price")
        t = el.get_text(strip=True) if el else ""
        return ("€" in t or "EUR" in t.upper()) and "$" not in t
    except Exception:
        return False

def _parse_precio(txt):
    """Convierte '€1,942.27' o '1.942,27 €' en entero. No admite dólares: eso se filtra antes."""
    t = re.sub(r'[^\d.,]', '', txt or "")
    if not t:
        return 0
    if "," in t and "." in t:
        if t.rfind(",") > t.rfind("."):
            t = t.replace(".", "").replace(",", ".")
        else:
            t = t.replace(",", "")
    elif "," in t:
        partes = t.split(",")
        t = t.replace(",", "") if len(partes[-1]) == 3 else t.replace(",", ".")
    try:
        return int(float(t))
    except ValueError:
        return 0

def _fijar_euro(url_pagina):
    """Pide a la tienda que muestre los precios en euros (la cookie de moneda queda en el navegador)."""
    global _EUR
    drv = _navegador()
    soup = BeautifulSoup(drv.page_source or "", 'html.parser')
    candidatos, vistas = [], []
    for a in soup.select('a[href*="id_currency"]'):
        txt = a.get_text(" ", strip=True)
        vistas.append(txt[:12])
        if "€" in txt or "EUR" in txt.upper() or "EURO" in txt.upper():
            candidatos.append(a.get("href"))
    for o in soup.select('option[value*="id_currency"]'):
        txt = o.get_text(" ", strip=True)
        vistas.append(txt[:12])
        if "€" in txt or "EUR" in txt.upper():
            candidatos.append(o.get("value"))
    sep = "&" if "?" in url_pagina else "?"
    for n in range(1, 8):
        candidatos.append(f"{url_pagina}{sep}SubmitCurrency=1&id_currency={n}")
    for href in candidatos:
        try:
            drv.get(href)
            time.sleep(2)
            if _precio_en_euros(drv.page_source or ""):
                _EUR = True
                print("   💱 Moneda fijada en euros", flush=True)
                return True
        except Exception:
            continue
    _EUR = False
    print(f"   💱 No se pudo fijar euros. Monedas detectadas: {sorted(set(vistas))}", flush=True)
    return False

def descargar_html(url, headers, timeout=20):
    """Descarga una página. Si Cloudflare la bloquea, la abre con un navegador real."""
    status, texto = 0, ""
    if _DRIVER is None:
        try:
            r = requests.get(url, headers=headers, timeout=timeout)
            status, texto = r.status_code, r.text
        except Exception as e:
            print(f"   ⚠️ requests falló: {type(e).__name__}", flush=True)
        if status == 200 and not _bloqueado(status, texto) and _precio_en_euros(texto):
            return status, texto, "requests"
    try:
        drv = _navegador()
        drv.get(url)
        t0 = time.time()
        while time.time() - t0 < 40:
            titulo = (drv.title or "").lower()
            if "just a moment" not in titulo and "un momento" not in titulo:
                break
            time.sleep(2)
        html = drv.page_source or ""
        if _EUR is None and not _bloqueado(200, html) and "/en/" in url:
            if not _precio_en_euros(html):
                _fijar_euro(url)
                drv.get(url)
                time.sleep(2)
                html = drv.page_source or ""
            else:
                globals()["_EUR"] = True
        ok = not _bloqueado(200, html)
        return (200 if ok else 403), html, ("navegador" if ok else "navegador-bloqueado")
    except Exception as e:
        print(f"   ⚠️ navegador falló: {type(e).__name__}", flush=True)
        return status or 0, texto, "error"

def obtener_datos_remotos():
    _dbg = {"n": 0}
    _omitidos_moneda = {"n": 0}
    total_productos = []
    productos_unicos = {}
    hoy = datetime.now().strftime("%d/%m/%Y")
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0'}

    print(f"--- FASE 1: ESCANEANDO {len(URLS_PAGINAS)} PÁGINAS ---")

    for idx, url in enumerate(URLS_PAGINAS, 1):
        try:
            print(f"   Scaneando página {idx}...")
            st, html, via = descargar_html(url, headers, timeout=20)
            soup = BeautifulSoup(html, 'html.parser')
            if idx <= 2:
                print(f"   🌐 vía: {via} (HTTP {st})", flush=True)

            n_items = len(soup.select("article.product-miniature")) or len(soup.select("div.product_desc"))
            if n_items == 0 and idx <= 3:
                class _R: pass
                _r = _R(); _r.status_code = st; _r.text = html; _r.headers = {}
                _diagnostico_respuesta(_r, soup, n_items)

            tarjetas = soup.select("article.product-miniature") or soup.select("div.product_desc")
            for item in tarjetas:
                link_tag = item.select_one('h3.product-title a, h3[itemprop="name"] a')
                if idx == 1 and _dbg["n"] < 4 and link_tag:
                    _dbg["n"] += 1
                    _p = item.select_one(".price")
                    _g = item.select_one(".regular-price")
                    print(f"   🔎 TARJETA: título='{link_tag.get_text(' ', strip=True)[:90]}' · precio='{_p.get_text(strip=True) if _p else None}' · anterior='{_g.get_text(strip=True) if _g else None}'", flush=True)
                if not link_tag or " - " not in link_tag.text:
                    continue

                titulo_completo = link_tag.get_text(" ", strip=True)
                url_imp = link_tag['href']
                nombre = quitar_5g(titulo_completo.split(" - ")[0].strip())

                if any(k in nombre.upper() for k in ["TAB", "IPAD", "PAD"]):
                    continue
                if es_excluido(nombre):
                    continue

                specs = titulo_completo.split(" - ")[1].strip()
                if "/" not in specs:
                    continue

                enviado_desde = detectar_enviado_desde(titulo_completo)
                memoria = specs.split("/")[0].strip()
                # Solo móviles: la RAM tiene que ser tipo "12GB". Portátiles ("Ultra U7") y similares se descartan.
                if not re.fullmatch(r"\d{1,2}\s*GB", memoria, flags=re.I) or any(k in nombre.upper() for k in ["BOOK", "LAPTOP", "WATCH", "BUDS", "BAND"]):
                    continue

                cap_raw = specs.split("/")[1].strip().upper()
                if "TB" in cap_raw:
                    capacidad = cap_raw
                elif "GB" in cap_raw:
                    capacidad = cap_raw
                else:
                    capacidad = cap_raw.replace("B", "GB") if cap_raw.endswith("B") else f"{cap_raw}GB"

                if item.name == "article":
                    p_cont = item
                else:
                    p_cont = item.find_next_sibling("div", class_="product-price-and-shipping") or item.parent.select_one(".product-price-and-shipping")
                p_act_el = p_cont.select_one(".price") if p_cont else item.parent.select_one(".price")
                _txt_act = p_act_el.get_text(strip=True) if p_act_el else ""
                if "$" in _txt_act and "€" not in _txt_act:
                    _omitidos_moneda["n"] += 1
                    continue
                p_act = _parse_precio(_txt_act)

                p_reg_el = p_cont.select_one(".regular-price") if p_cont else None
                p_reg = _parse_precio(p_reg_el.get_text(strip=True)) if p_reg_el else p_act
                if p_reg < p_act:
                    p_reg = p_act

                _st, _html, _via = descargar_html(url_imp, headers, timeout=15)
                det_soup = BeautifulSoup(_html, 'html.parser')
                img = det_soup.find("meta", property="og:image")["content"] if det_soup.find("meta", property="og:image") else ""

                # El precio de la ficha manda sobre el de la tarjeta del listado (la tarjeta a veces va desfasada).
                try:
                    _pf_txt, _pf_attr = "", ""
                    _el_pf = det_soup.select_one(".product-prices .current-price .price, .current-price-value, .current-price .price, .product-price .price")
                    if _el_pf:
                        _pf_txt = _el_pf.get_text(strip=True)
                        _pf_attr = _el_pf.get("content", "") or ""
                    _meta_pf = det_soup.find("meta", property="product:price:amount")
                    _pf = 0
                    if _pf_txt and "$" not in _pf_txt:
                        _pf = _parse_precio(_pf_txt)
                    elif _pf_attr:
                        _pf = int(float(_pf_attr))
                    elif _meta_pf and _meta_pf.get("content") and not _pf_txt:
                        _cur = det_soup.find("meta", property="product:price:currency")
                        if not _cur or (_cur.get("content", "").upper() == "EUR"):
                            _pf = int(float(_meta_pf["content"]))
                    if _pf and _pf != p_act:
                        print(f"   💶 PRECIO FICHA ≠ TARJETA: tarjeta {p_act}€ · ficha {_pf}€ -> se usa el de la ficha ({nombre})", flush=True)
                        p_act = _pf
                        if p_reg < p_act:
                            p_reg = p_act
                    elif not _pf:
                        print(f"   ⚠️ No se pudo leer el precio de la ficha ({nombre}); se usa el de la tarjeta {p_act}€", flush=True)
                except Exception as _e:
                    print(f"   ⚠️ Error leyendo precio de ficha ({nombre}): {type(_e).__name__}", flush=True)

                avail_tag = det_soup.select_one("#product-availability, .product-quantities")
                stock_txt = avail_tag.get_text().strip() if avail_tag else det_soup.get_text()
                match_stock = re.search(r'(\d+)', stock_txt)
                cantidad = match_stock.group(1) if match_stock else ("Disponible" if "in stock" in stock_txt.lower() else "0")

                producto = {
                    "nombre": nombre,
                    "memoria": memoria,
                    "capacidad": capacidad,
                    "precio_actual": p_act,
                    "precio_regular": p_reg,
                    "img": img,
                    "url_imp": url_imp,
                    "version": obtener_version(nombre, titulo_completo, enviado_desde),
                    "enviado_desde": enviado_desde,
                    "fecha": hoy,
                    "en_stock": (cantidad != "0"),
                    "cantidad": cantidad,
                    "pagina": idx
                }

                total_productos.append(producto)

                clave = construir_clave_producto(producto)
                existente = productos_unicos.get(clave)
                if not existente:
                    productos_unicos[clave] = producto
                else:
                    print(f"   ♻️ Duplicado remoto detectado: {nombre} | {memoria} | {capacidad} | páginas {existente['pagina']} y {idx}")

                    # Preferimos la entrada con stock y, si ambas tienen stock, el precio más bajo.
                    if producto['en_stock'] and not existente['en_stock']:
                        productos_unicos[clave] = producto
                    elif producto['en_stock'] == existente['en_stock'] and producto['precio_actual'] < existente['precio_actual']:
                        productos_unicos[clave] = producto
        except Exception as e:
            print(f"   ⚠️ Error escaneando página {idx}: {e}")
            continue

    remotos_unicos = list(productos_unicos.values())
    if _omitidos_moneda["n"]:
        print(f"   ⛔ Omitidos por estar el precio en dólares: {_omitidos_moneda['n']}", flush=True)
    print(f"   ✅ Total productos encontrados: {len(total_productos)}")
    print(f"   ✅ Total productos únicos: {len(remotos_unicos)}")
    return remotos_unicos

# --- FASE 2: SINCRONIZACIÓN ---
def retirar_obsoletos(locales, vistos_ids, n_remotos, lista_completa=True, minimo=10, ratio=0.4):
    """Envía a la papelera (reversible 30 días) los anuncios de esta tienda que ya no aparecen.
    Solo actúa si la lectura de hoy parece fiable, para no vaciar la web por un fallo puntual."""
    obsoletos = [l for l in locales if l["id"] not in vistos_ids]
    if not obsoletos:
        print("\n🧹 Obsoletos: no hay ninguno.", flush=True)
        return []
    if not lista_completa:
        print(f"\n🧹 Obsoletos: {len(obsoletos)} sin aparecer, pero el listado de hoy está recortado. No se retira nada.", flush=True)
        return []
    if n_remotos < minimo or n_remotos < ratio * max(len(locales), 1):
        print(f"\n🧹 Obsoletos: la lectura de hoy parece incompleta ({n_remotos} productos frente a {len(locales)} en la web). No se retira nada.", flush=True)
        return []
    retirados = []
    for l in obsoletos:
        try:
            res = wcapi.delete(f"products/{l['id']}", params={"force": False})
            if res.status_code in (200, 201):
                retirados.append({"nombre": l.get("nombre", ""), "id": l["id"], "razon": "Ya no aparece en la tienda"})
                print(f"   🧹 RETIRADO (papelera): {l.get('nombre','')} (ID {l['id']})", flush=True)
            else:
                print(f"   ⚠️ No se pudo retirar ID {l['id']}: HTTP {res.status_code}", flush=True)
        except Exception as e:
            print(f"   ⚠️ No se pudo retirar ID {l['id']}: {type(e).__name__}", flush=True)
    return retirados

def sincronizar(remotos):
    print(f"--- FASE 2: SINCRONIZANDO ---")
    cache_categorias = obtener_todas_las_categorias()
    locales = []
    locales_index = {}
    locales_combo_index = {}
    locales_url_index = {}
    page = 1

    while True:
        res = wcapi.get("products", params={"per_page": 100, "page": page}).json()
        if not res or "message" in res:
            break

        for p in res:
            meta = {m['key']: str(m['value']) for m in p.get('meta_data', [])}
            if "tradingshenzhen.com" in meta.get('importado_de', '').lower():
                local = {"id": p['id'], "nombre": p['name'], "meta": meta, "tiene_foto": bool(p.get('images'))}
                locales.append(local)

                producto_local = {
                    "nombre": p['name'],
                    "memoria": meta.get('memoria', ''),
                    "capacidad": meta.get('capacidad', ''),
                    "version": meta.get('version', ''),
                    "enviado_desde": meta.get('enviado_desde', ''),
                    "url_imp": meta.get('enlace_de_compra_importado', ''),
                }
                clave_local = construir_clave_producto(producto_local)
                clave_combo_local = construir_clave_combo(producto_local)
                clave_url_local = construir_clave_url(producto_local)
                locales_index[clave_local] = local
                locales_combo_index[clave_combo_local] = local
                if clave_url_local:
                    locales_url_index[clave_url_local] = local

        if len(res) < 100:
            break
        page += 1

    procesados_run = set()
    vistos_ids = set()
    urls_remotas = {construir_clave_url(x) for x in remotos if construir_clave_url(x)}

    for r in remotos:
        try:
            print("-" * 60)
            print(f"Detectado {r['nombre']} (Página {r['pagina']})")
            print(f"1) Nombre:          {r['nombre']}")
            print(f"2) Memoria:         {r['memoria']}")
            print(f"3) Capacidad:       {r['capacidad']}")
            print(f"4) Versión ROM:     {r['version']}")
            print(f"5) Precio Actual:   {r['precio_actual']}€")
            print(f"6) Precio Original: {r['precio_regular']}€")
            print(f"7) Enviado desde:   {r['enviado_desde']}")
            print(f"8) Stock Real:      {r['cantidad']}")
            print(f"9) URL Imagen:      {r['img'][:75]}...")
            print(f"10) Enlace Compra:  {r['url_imp']}")

            clave_r = construir_clave_producto(r)
            clave_combo_r = construir_clave_combo(r)
            clave_url_r = construir_clave_url(r)
            if clave_r in procesados_run:
                print("   ⏭️ IGNORADO: ya procesado en este mismo run.")
                continue
            procesados_run.add(clave_r)

            # Primero por enlace exacto (dos anuncios del mismo modelo pueden tener enlaces y precios distintos,
            # p. ej. versión HK y versión normal); la combinación nombre+memoria+capacidad solo sirve
            # si ese anuncio local no pertenece a otro enlace que sigue vivo en la tienda.
            match = locales_url_index.get(clave_url_r) if clave_url_r else None
            if not match:
                match = locales_index.get(clave_r)
            if not match:
                cand = locales_combo_index.get(clave_combo_r)
                if cand:
                    url_cand = normalizar_url_clave(cand["meta"].get("enlace_de_compra_importado", ""))
                    if not url_cand or ("url::" + url_cand) not in urls_remotas:
                        match = cand

            if match:
                vistos_ids.add(match["id"])
            _img_carpeta = url_imagen_carpeta(r['nombre'])
            if _img_carpeta:
                r['img'] = _img_carpeta
                if match and r['en_stock'] and (str(match['meta'].get('imagen_producto', '')) != _img_carpeta or not match.get('tiene_foto')):
                    try:
                        wcapi.put(f"products/{match['id']}", {"images": [{"src": _img_carpeta}],
                                  "meta_data": [{"key": "imagen_producto", "value": _img_carpeta}]})
                        match['meta']['imagen_producto'] = _img_carpeta
                        match['tiene_foto'] = True
                        print(f"   🖼️ FOTO PUESTA (carpeta) -> {r['nombre']} (ID: {match['id']})")
                    except Exception as e:
                        print(f"   ⚠️ No se pudo poner la foto de carpeta: {e}")
            if match and r['en_stock'] and not match.get('tiene_foto'):
                try:
                    _, _id_h = resolver_jerarquia(r['nombre'], cache_categorias)
                    _imgs = imagenes_producto(cache_categorias, _id_h, r.get('img'), "")
                    if _imgs:
                        wcapi.put(f"products/{match['id']}", {"images": _imgs})
                        match['tiene_foto'] = True
                        print(f"   🖼️ FOTO PUESTA (faltaba) -> {r['nombre']} (ID: {match['id']})")
                except Exception as e:
                    print(f"   ⚠️ No se pudo poner la foto a {r['nombre']}: {e}")
            url_aff = f"{r['url_imp']}{ID_AFILIADO_TRADINGSENZHEN}"
            url_final = acortar_url(url_aff)

            flag_emoji = "🇪🇺 " if r['enviado_desde'] == "Europa" else "🇨🇳 "
            envio_telegram = f"{flag_emoji}{r['enviado_desde']}"

            if match:
                if not r['en_stock']:
                    wcapi.delete(f"products/{match['id']}", params={"force": True})
                    summary_eliminados.append({"nombre": r['nombre'], "id": match['id'], "razon": "Sin Stock"})
                    print("   ❌ ELIMINADO de la web por falta de stock.")
                    continue

                p_acf = int(float(match['meta'].get('precio_actual', 0)))
                if str(match.get('nombre', '')) != r['nombre']:
                    try:
                        wcapi.put(f"products/{match['id']}", {"name": r['nombre'], "meta_data": [{"key": "nombre_movil_final", "value": r['nombre']}]})
                        print(f"   ✏️ RENOMBRADO: {match.get('nombre', '')} -> {r['nombre']}")
                    except Exception as e:
                        print(f"   ⚠️ No se pudo renombrar ID {match['id']}: {type(e).__name__}")
                version_cambia = match['meta'].get('version', '') != r['version']
                if r['precio_actual'] != p_acf or version_cambia:
                    cambio_str = f"{p_acf}€ -> {r['precio_actual']}€"
                    if version_cambia:
                        cambio_str += f" (versión: {match['meta'].get('version', '')} -> {r['version']})"
                    print(f"   🔄 ACTUALIZANDO: {cambio_str}")

                    wcapi.put(f"products/{match['id']}", {
                        "sale_price": str(r['precio_actual']),
                        "regular_price": str(r['precio_regular']),
                        "meta_data": [
                            {"key": "precio_actual", "value": str(r['precio_actual'])},
                            {"key": "version", "value": r['version']},
                            {"key": "enviado_desde_tg", "value": envio_telegram},
                            {"key": "imagen_producto", "value": r['img']}
                        ]
                    })

                    summary_actualizados.append({"nombre": r['nombre'], "id": match['id'], "cambio": cambio_str})
                else:
                    summary_ignorados.append({"nombre": r['nombre'], "id": match['id']})
                    print("   ⏭️ IGNORADO: Ya está actualizado.")

                    # Si el producto está al día pero no tiene la ACF "imagen_producto", la guardamos igualmente
                    if r.get("img") and (not match.get("meta", {}).get("imagen_producto")):
                        try:
                            wcapi.put(f"products/{match['id']}", {
                                "meta_data": [
                                    {"key": "imagen_producto", "value": r["img"]},
                                ]
                            })
                        except Exception as e:
                            print(f"   ⚠️ No se pudo guardar ACF imagen_producto: {e}")
            elif r['en_stock']:
                print("   🆕 CREANDO PRODUCTO NUEVO...")
                id_p, id_h = resolver_jerarquia(r['nombre'], cache_categorias)

                data = {
                    "name": r['nombre'],
                    "type": "simple",
                    "status": "publish",
                    "regular_price": str(r['precio_regular']),
                    "sale_price": str(r['precio_actual']),
                    "categories": [{"id": id_p}, {"id": id_h}] if id_h else [{"id": id_p}] if id_p else [],
                    "images": imagenes_producto(cache_categorias, id_h, r['img'], _img_carpeta or ""),
                    "meta_data": [
                        {"key": "_odm_nombre_original", "value": nombre_original(r['nombre'])},
                        {"key": "nombre_movil_final", "value": r['nombre']},
                        {"key": "importado_de", "value": ID_IMPORTACION},
                        {"key": "fecha", "value": r['fecha']},
                        {"key": "memoria", "value": r['memoria']},
                        {"key": "capacidad", "value": r['capacidad']},
                        {"key": "version", "value": r['version']},
                        {"key": "fuente", "value": "Tradingshenzhen"},
                        {"key": "precio_actual", "value": str(r['precio_actual'])},
                        {"key": "precio_original", "value": str(r['precio_regular'])},
                        {"key": "codigo_de_descuento", "value": "OFERTA PROMO"},
                        {"key": "enviado_desde", "value": r['enviado_desde']},
                        {"key": "enviado_desde_tg", "value": envio_telegram},
                        {"key": "imagen_producto", "value": r['img']},
                        {"key": "enlace_de_compra_importado", "value": r['url_imp']},
                        {"key": "url_sin_acortar_con_mi_afiliado", "value": url_aff},
                        {"key": "url_oferta", "value": url_final}
                    ]
                }

                intentos = 0
                max_intentos = 10
                creado = False

                while intentos < max_intentos and not creado:
                    intentos += 1
                    try:
                        res = wcapi.post("products", data)
                        if res.status_code in [200, 201]:
                            creado = True
                            prod_res = res.json()
                            summary_creados.append({"nombre": r['nombre'], "id": prod_res.get('id')})
                            vistos_ids.add(prod_res.get('id'))

                            url_short = acortar_url(prod_res.get('permalink'))
                            if url_short:
                                wcapi.put(f"products/{prod_res.get('id')}", {
                                    "meta_data": [{"key": "url_post_acortada", "value": url_short}]
                                })

                            nuevo_local = {
                                "id": prod_res.get('id'),
                                "nombre": r['nombre'],
                                "meta": {
                                    "enlace_de_compra_importado": r['url_imp'],
                                    "precio_actual": str(r['precio_actual']),
                                    "precio_original": str(r['precio_regular']),
                                    "memoria": r['memoria'],
                                    "capacidad": r['capacidad'],
                                    "version": r['version'],
                                    "enviado_desde": r['enviado_desde'],
                                    "imagen_producto": r['img'],
                                }
                            }
                            locales.append(nuevo_local)
                            locales_index[clave_r] = nuevo_local
                            locales_combo_index[clave_combo_r] = nuevo_local
                            if clave_url_r:
                                locales_url_index[clave_url_r] = nuevo_local

                            print(f"   ✅ CREADO -> ID: {prod_res.get('id')}")
                        else:
                            time.sleep(15)
                    except:
                        time.sleep(60)

            else:
                summary_sin_stock_nuevos.append(r['nombre'])

        except:
            print(f"   ❌ ERROR en {r['nombre']}")
            summary_fallidos.append(r['nombre'])

    summary_eliminados.extend(retirar_obsoletos(locales, vistos_ids, len(remotos)))

    print("\n" + "="*60)
    print(f"📋 RESUMEN DE EJECUCIÓN ({datetime.now().strftime('%Y-%m-%d %H:%M:%S')})")
    print("="*60)

    print(f"a) ARTÍCULOS CREADOS ({len(summary_creados)}):")
    for item in summary_creados:
        print(f"- {item['nombre']} (ID: {item['id']})")

    print("-" * 40)
    print(f"b) ARTÍCULOS ELIMINADOS ({len(summary_eliminados)}):")
    for item in summary_eliminados:
        print(f"- {item['nombre']} (ID: {item['id']}) - {item['razon']}")

    print("-" * 40)
    print(f"c) ARTÍCULOS ACTUALIZADOS ({len(summary_actualizados)}):")
    for item in summary_actualizados:
        print(f"- {item['nombre']} (ID: {item['id']}): {item['cambio']}")

    print("-" * 40)
    print(f"d) ARTÍCULOS IGNORADOS ({len(summary_ignorados)}):")
    for item in summary_ignorados:
        print(f"- {item['nombre']} (ID: {item['id']})")

    print("-" * 40)
    print(f"e) NUEVOS SIN STOCK ({len(summary_sin_stock_nuevos)}):")
    for item in summary_sin_stock_nuevos:
        print(f"- {item}")

    print("-" * 40)
    print(f"f) FALLIDOS ({len(summary_fallidos)}):")
    for item in summary_fallidos:
        print(f"- {item}")

    print("="*60)

if __name__ == '__main__':
    remotos = obtener_datos_remotos()
    if remotos:
        sincronizar(remotos)

