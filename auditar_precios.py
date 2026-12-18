"""Auditoría de precios (solo lectura).

Recorre los productos de la web, abre la ficha de la tienda de origen y compara el precio de la web con el real.
No cambia nada en la web. Deja un informe en el log y un CSV (auditoria_precios.csv).

Variables de entorno:
  WP_URL, WP_KEY, WP_SECRET   claves de WooCommerce
  AUD_EXCLUIR     importadores a saltar (separados por coma, se busca en importado_de). Por defecto: Telegram_Chinabay,tradingshenzhen
  AUD_SOLO        si se indica, solo estas fuentes (p. ej. "Amazon,Carrefour"); vacío = todas
  AUD_MAX         máximo de productos a revisar (0 = todos)
  AUD_TOLERANCIA  diferencia aceptada en % (por defecto 5)
"""
import csv
import json
import os
import re
import sys
import time
import threading
import unicodedata
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup
from woocommerce import API

WP_URL = os.environ.get("WP_URL", "")
EXCLUIR = [x.strip().lower() for x in os.environ.get("AUD_EXCLUIR", "Telegram_Chinabay,tradingshenzhen").split(",") if x.strip()]
SOLO = [x.strip().lower() for x in os.environ.get("AUD_SOLO", "").split(",") if x.strip()]
MAX = int(os.environ.get("AUD_MAX", "0") or 0)
TOL = float(os.environ.get("AUD_TOLERANCIA", "5") or 5) / 100.0

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "es-ES,es;q=0.9",
    "Accept": "text/html,application/xhtml+xml",
}

wcapi = API(url=WP_URL, consumer_key=os.environ.get("WP_KEY", ""), consumer_secret=os.environ.get("WP_SECRET", ""),
            version="wc/v3", timeout=60)

_lock = threading.Lock()
_ultimo_host = defaultdict(float)


def _esperar_host(host, pausa=1.2):
    """Una petición como mucho cada 'pausa' segundos a la misma tienda."""
    with _lock:
        ahora = time.time()
        t = max(ahora, _ultimo_host[host] + pausa)
        _ultimo_host[host] = t
    if t > ahora:
        time.sleep(t - ahora)


def _num(txt):
    """'1.299,99 €' / '1299.99' -> 1299.99"""
    if txt is None:
        return None
    s = str(txt).strip()
    s = re.sub(r"[^\d.,]", "", s)
    if not s:
        return None
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".") if s.rfind(",") > s.rfind(".") else s.replace(",", "")
    elif "," in s:
        s = s.replace(",", ".")
    elif s.count(".") == 1 and len(s.split(".")[1]) == 3:
        s = s.replace(".", "")     # 1.299 -> 1299
    try:
        v = float(s)
    except ValueError:
        return None
    return v if 20 <= v <= 6000 else None


def _walk(x, out):
    if isinstance(x, dict):
        if "offers" in x:
            o = x["offers"]
            for of in (o if isinstance(o, list) else [o]):
                if isinstance(of, dict):
                    out.append(of)
        for v in x.values():
            _walk(v, out)
    elif isinstance(x, list):
        for v in x:
            _walk(v, out)


def leer_ficha(html):
    """Devuelve (precio, titulo, agotado). precio None si no se pudo leer."""
    soup = BeautifulSoup(html, "lxml")
    titulo = ""
    h1 = soup.find("h1")
    if h1:
        titulo = h1.get_text(" ", strip=True)
    if not titulo:
        og = soup.find("meta", property="og:title")
        titulo = (og.get("content") if og else "") or (soup.title.get_text(" ", strip=True) if soup.title else "")
    precios, agotado = [], False
    for sc in soup.find_all("script", type=re.compile("ld\\+json", re.I)):
        try:
            data = json.loads(sc.string or sc.get_text() or "")
        except Exception:
            continue
        ofertas = []
        _walk(data, ofertas)
        for of in ofertas:
            cur = str(of.get("priceCurrency", "EUR")).upper()
            if cur not in ("EUR", ""):
                continue
            p = _num(of.get("price") or of.get("lowPrice"))
            if p:
                precios.append(p)
            if "outofstock" in str(of.get("availability", "")).lower():
                agotado = True
    if not precios:
        for sel in ({"itemprop": "price"}, {"property": "product:price:amount"}, {"property": "og:price:amount"}):
            m = soup.find("meta", attrs=sel) or soup.find(attrs=sel)
            if m:
                p = _num(m.get("content") or m.get("value") or m.get_text())
                if p:
                    precios.append(p)
                    break
    if not precios:
        a = soup.select_one(".a-price .a-offscreen")          # Amazon
        if a:
            p = _num(a.get_text())
            if p:
                precios.append(p)
    return (precios[0] if precios else None), titulo, agotado


def _tokens(nombre):
    n = unicodedata.normalize("NFKD", nombre or "").encode("ascii", "ignore").decode().lower().replace("+", " plus ")
    return [t for t in re.findall(r"[a-z0-9]+", n) if t not in ("5g", "4g", "de", "plus") or t == "plus"]


def titulo_coincide(nombre, titulo):
    """La ficha debe nombrar el mismo modelo (todas las palabras del nombre de la web)."""
    t = unicodedata.normalize("NFKD", titulo or "").encode("ascii", "ignore").decode().lower().replace("+", " plus ")
    t = " ".join(re.findall(r"[a-z0-9]+", t))
    palabras = [x for x in _tokens(nombre)]
    if not all(re.search(r"(?<![a-z0-9])" + re.escape(p) + r"(?![a-z0-9])", t) for p in palabras):
        return False
    # La ficha no puede ser de una variante mayor (S25 vs S25 Ultra, Reno14 vs Reno14 Pro)
    extra = {"ultra", "pro", "plus", "max", "lite", "fe", "mini", "fold", "flip", "edge", "air", "neo", "turbo"}
    return not ((extra & set(t.split())) - set(palabras))


def revisar(p):
    url = p["url"]
    host = re.sub(r"^www\.", "", urlparse(url).netloc)
    res = dict(p, host=host, precio_real="", titulo_ficha="", estado="", detalle="")
    if not url.startswith("http"):
        res.update(estado="sin_url")
        return res
    html, code = None, None
    for intento in range(2):
        try:
            _esperar_host(host)
            r = requests.get(url, headers=HEADERS, timeout=30, allow_redirects=True)
            code = r.status_code
            if code == 200:
                html = r.text
            break
        except requests.RequestException as e:
            res["detalle"] = e.__class__.__name__
            time.sleep(2)
    if code in (404, 410):
        res.update(estado="ficha_no_existe", detalle=f"HTTP {code}")
        return res
    if code != 200 or not html:
        res.update(estado="bloqueada_o_error", detalle=res["detalle"] or f"HTTP {code}")
        return res
    low = html[:20000].lower()
    if any(x in low for x in ("captcha", "robot check", "are you a human", "verifica que eres", "access denied")) and "ld+json" not in low:
        res.update(estado="bloqueada_o_error", detalle="captcha / acceso denegado")
        return res
    precio, titulo, agotado = leer_ficha(html)
    res["titulo_ficha"] = titulo[:120]
    if precio is None:
        res.update(estado="precio_no_legible", detalle="agotado" if agotado else "")
        return res
    res["precio_real"] = precio
    if titulo and not titulo_coincide(p["nombre"], titulo):
        res.update(estado="ficha_otro_modelo", detalle=f"web: {p['nombre']}")
        return res
    if agotado:
        res.update(estado="agotado", detalle="la ficha dice sin stock")
        return res
    dif = (p["precio_web"] - precio) / precio
    if abs(dif) <= TOL:
        res.update(estado="ok")
    elif dif < 0:
        res.update(estado="web_mas_barata", detalle=f"{dif*100:+.0f}%")     # oferta falsa: lo grave
    else:
        res.update(estado="web_mas_cara", detalle=f"{dif*100:+.0f}%")
    return res


def cargar_productos():
    out, page = [], 1
    while True:
        r = wcapi.get("products", params={"per_page": 100, "page": page, "status": "publish"})
        res = r.json()
        if not res or isinstance(res, dict):
            break
        for p in res:
            meta = {m["key"]: str(m.get("value", "")) for m in p.get("meta_data", [])}
            imp = meta.get("importado_de", "")
            if any(x in imp.lower() for x in EXCLUIR):
                continue
            ofertas_raw = meta.get("ofertas_tiendas", "")
            ofertas = []
            if ofertas_raw:
                try:
                    parsed = json.loads(ofertas_raw)
                    if isinstance(parsed, list):
                        ofertas = [o for o in parsed if isinstance(o, dict) and o.get("tienda")]
                except Exception:
                    ofertas = []
            if ofertas:
                for o in ofertas:
                    fuente = str(o.get("tienda", "")).strip()
                    if SOLO and fuente.lower() not in SOLO:
                        continue
                    url = o.get("url_limpia") or o.get("enlace_importado") or o.get("url_importada") or ""
                    try:
                        pw = float(str(o.get("precio") or 0).replace(",", "."))
                    except ValueError:
                        pw = 0
                    out.append({"id": p["id"], "nombre": p.get("name", ""), "fuente": fuente, "importado_de": imp[:40],
                                "precio_web": pw, "url": url, "enlace": p.get("permalink", "")})
                continue
            fuente = meta.get("fuente", "")
            if SOLO and fuente.lower() not in SOLO:
                continue
            url = meta.get("url_importada_sin_afiliado") or meta.get("enlace_de_compra_importado") or ""
            try:
                pw = float(meta.get("precio_actual") or p.get("price") or 0)
            except ValueError:
                pw = 0
            out.append({"id": p["id"], "nombre": p.get("name", ""), "fuente": fuente, "importado_de": imp[:40],
                        "precio_web": pw, "url": url, "enlace": p.get("permalink", "")})
        if len(res) < 100:
            break
        page += 1
    return out


def main():
    print("=== AUDITORÍA DE PRECIOS (solo lectura, no cambia nada) ===", flush=True)
    productos = cargar_productos()
    if MAX:
        productos = productos[:MAX]
    print(f"Productos a revisar: {len(productos)} (excluidos: {', '.join(EXCLUIR) or 'ninguno'})", flush=True)
    resultados = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for i, r in enumerate(ex.map(revisar, productos), 1):
            resultados.append(r)
            if i % 50 == 0:
                print(f"   revisados {i}/{len(productos)}", flush=True)

    campos = ["id", "estado", "detalle", "nombre", "fuente", "precio_web", "precio_real", "titulo_ficha", "host", "url", "enlace"]
    with open("auditoria_precios.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos, extrasaction="ignore")
        w.writeheader()
        w.writerows(sorted(resultados, key=lambda x: (x["estado"], x["fuente"], x["nombre"])))

    print("\n" + "=" * 70 + "\nRESUMEN POR TIENDA\n" + "=" * 70, flush=True)
    por_fuente = defaultdict(Counter)
    for r in resultados:
        por_fuente[r["fuente"] or "(sin fuente)"][r["estado"]] += 1
    for fte, c in sorted(por_fuente.items(), key=lambda x: -sum(x[1].values())):
        print(f"{fte:<20} total {sum(c.values()):>4} | " + ", ".join(f"{k} {v}" for k, v in c.most_common()), flush=True)
    tot = Counter(r["estado"] for r in resultados)
    print("\nTOTAL: " + ", ".join(f"{k} {v}" for k, v in tot.most_common()), flush=True)

    for est, titulo in (("web_mas_barata", "WEB MÁS BARATA QUE LA TIENDA (oferta falsa)"), ("web_mas_cara", "WEB MÁS CARA QUE LA TIENDA"),
                        ("ficha_no_existe", "LA FICHA YA NO EXISTE (obsoleto)"), ("agotado", "AGOTADOS"), ("ficha_otro_modelo", "LA FICHA ES DE OTRO MODELO")):
        lst = [r for r in resultados if r["estado"] == est]
        if not lst:
            continue
        print(f"\n--- {titulo}: {len(lst)} ---", flush=True)
        for r in lst[:60]:
            print(f"ID {r['id']} | {r['fuente']} | {r['nombre']} | web {r['precio_web']:.0f}€ | tienda {r['precio_real'] or '-'}€ {r['detalle']} | {r['url'][:110]}", flush=True)
        if len(lst) > 60:
            print(f"   ... y {len(lst) - 60} más (están en el CSV)", flush=True)
    print("\nEl detalle completo está en el CSV 'auditoria_precios' (Artifacts de la ejecución).", flush=True)


if __name__ == "__main__":
    main()
