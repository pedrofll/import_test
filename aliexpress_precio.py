"""Precio previo de AliExpress ("Precio más bajo de los últimos 30 días antes del descuento").

Ese texto lo pinta la página con JavaScript, no viene en el HTML descargado con requests,
así que se abre la ficha con un navegador (Playwright). Si algo falla (Playwright sin instalar,
bloqueo, sin texto) devuelve (None, motivo) y el scraper se queda con precio original = precio actual.
"""
import json
import re
import subprocess
import sys

_cache = {}

_PATRONES = (
    r"Precio m[aá]s bajo de los [uú]ltimos 30 d[ií]as antes del descuento\s*([\d.]+,\d{1,2})\s*€",
    r"Precio m[aá]s bajo de los [uú]ltimos 30 d[ií]as antes del descuento\s*€\s*([\d.]+,\d{1,2})",
    r"Lowest price in the last 30 days before (?:the )?discount\s*[€$]?\s*([\d,]+\.\d{1,2})",
)


def _a_numero(txt: str):
    t = txt.strip()
    if "," in t and t.rfind(",") > t.rfind("."):
        t = t.replace(".", "").replace(",", ".")
    else:
        t = t.replace(",", "")
    try:
        return float(t)
    except ValueError:
        return None


def extraer_precio_previo(texto: str):
    """Busca el precio previo en el texto visible de la ficha. Devuelve float o None."""
    for p in _PATRONES:
        m = re.search(p, texto or "", flags=re.I)
        if m:
            v = _a_numero(m.group(1))
            if v and v > 0:
                return v
    return None


def _leer_ficha(item: str):
    """Abre la ficha con Playwright y devuelve su texto visible. Se ejecuta en un proceso aparte
    (Playwright sync no puede usarse dentro del bucle asyncio de Tel_china)."""
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        nav = p.chromium.launch(headless=True)
        ctx = nav.new_context(
            locale="es-ES", timezone_id="Europe/Madrid",
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            viewport={"width": 1366, "height": 900},
        )
        ctx.add_cookies([{"name": "aep_usuc_f", "value": "site=esp&c_tp=EUR&region=ES&b_locale=es_ES",
                          "domain": ".aliexpress.com", "path": "/"}])
        pag = ctx.new_page()
        pag.route("**/*", lambda r: r.abort() if r.request.resource_type in ("image", "font", "media") else r.continue_())
        pag.goto(f"https://es.aliexpress.com/item/{item}.html", wait_until="domcontentloaded", timeout=45000)
        try:
            pag.wait_for_function("document.body && /Precio m[aá]s bajo|Lowest price/i.test(document.body.innerText)", timeout=25000)
        except Exception:
            pass
        texto = pag.evaluate("document.body ? document.body.innerText : ''")
        nav.close()
    return texto


def precio_previo_aliexpress(url: str):
    """(precio_entero_o_None, motivo). Solo usa el identificador del artículo de la URL."""
    m = re.search(r"/item/(\d+)\.html", url or "")
    if not m:
        return None, "sin id de artículo en la URL"
    item = m.group(1)
    if item in _cache:
        return _cache[item]
    res = (None, "sin texto de precio previo")
    try:
        r = subprocess.run([sys.executable, __file__, item], capture_output=True, text=True, timeout=120)
        linea = (r.stdout.strip().splitlines() or [""])[-1]
        datos = json.loads(linea) if linea.startswith("{") else {}
        if datos.get("error"):
            res = (None, str(datos["error"])[:160])
        else:
            v = extraer_precio_previo(datos.get("texto", ""))
            res = (int(round(v)), "") if v else (None, "la ficha no muestra el precio previo (¿bloqueo o sin descuento?)")
        if not datos:
            res = (None, ("error del subproceso: " + (r.stderr or "").strip()[-160:]) or "subproceso sin salida")
    except Exception as e:
        res = (None, f"error {type(e).__name__}: {str(e)[:120]}")
    _cache[item] = res
    return res


if __name__ == "__main__":
    try:
        print(json.dumps({"texto": _leer_ficha(sys.argv[1])}))
    except Exception as e:
        print(json.dumps({"error": f"{type(e).__name__}: {str(e)[:150]}"}))
