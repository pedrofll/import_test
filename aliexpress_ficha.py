"""Comprobación contra la ficha real de AliExpress (precio y origen del envío).

La API de afiliados a veces devuelve un precio distinto del que ve el comprador en la ficha.
Antes de crear o actualizar un producto se abre la ficha con Playwright (reutiliza aliexpress_precio)
y se compara. Si no se puede leer, el producto NO se publica (mejor perder una oferta que publicar un precio falso).
"""
import json
import re
import subprocess
import sys

import aliexpress_precio as ap

TOLERANCIA = 0.05        # diferencia máxima admitida entre el precio de la API y el de la ficha
_cache = {}

_RE_PRECIO = re.compile(r"([\d.]+,\d{1,2})\s*€\s*\n?\s*Precio con IVA incluido", re.I)
_RE_PRECIO_EN = re.compile(r"€\s*([\d,]+\.\d{1,2})\s*\n?\s*(?:VAT included|Price includes VAT)", re.I)
_RE_ORIGEN = re.compile(r"Env[ií]o desde\s+([^\n\r]{2,40})", re.I)


def leer(texto: str):
    """(precio_float|None, origen|None) a partir del texto visible de la ficha."""
    precio = None
    m = _RE_PRECIO.search(texto or "")
    if m:
        precio = ap._a_numero(m.group(1))
    else:
        m = _RE_PRECIO_EN.search(texto or "")
        if m:
            precio = ap._a_numero(m.group(1))
    o = _RE_ORIGEN.search(texto or "")
    origen = o.group(1).strip() if o else None
    return precio, origen


def comprobar(item: str, precio_api: float):
    """Devuelve dict: ok (bool), precio_ficha, origen, motivo."""
    if item in _cache:
        datos = _cache[item]
    else:
        datos = {}
        try:
            r = subprocess.run([sys.executable, ap.__file__, item], capture_output=True, text=True, timeout=120)
            linea = (r.stdout.strip().splitlines() or [""])[-1]
            datos = json.loads(linea) if linea.startswith("{") else {}
            if not datos:
                datos = {"error": "subproceso sin salida: " + (r.stderr or "").strip()[-120:]}
        except Exception as e:
            datos = {"error": f"{type(e).__name__}: {str(e)[:100]}"}
        _cache[item] = datos
    if datos.get("error"):
        return {"ok": False, "precio_ficha": None, "origen": None, "legible": False, "motivo": f"no se pudo abrir la ficha ({datos['error'][:100]})"}
    precio, origen = leer(datos.get("texto", ""))
    if not precio:
        resumen = re.sub(r"\s+", " ", datos.get("texto", "") or "")[:300]
        return {"ok": False, "precio_ficha": None, "origen": origen, "legible": False,
                "motivo": f"no se pudo leer el precio de la ficha. Texto recibido ({len(datos.get('texto') or '')} car.): «{resumen}»"}
    if abs(precio - precio_api) > precio_api * TOLERANCIA:
        return {"ok": False, "precio_ficha": precio, "origen": origen,
                "motivo": f"precio de la ficha {precio:.2f}€ distinto al de la API {precio_api:.0f}€"}
    return {"ok": True, "precio_ficha": precio, "origen": origen, "motivo": ""}
