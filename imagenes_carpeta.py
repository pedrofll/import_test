"""Fotos propias de los móviles, guardadas en la carpeta imagenes/ del repositorio.

Nombre del archivo: modelo en minúsculas con guiones, sin 5G/4G final. Ej.: poco-x8s.png, realme-p4-lite.png
Formato recomendado: PNG cuadrado de 1024 x 1024 con fondo transparente (ver imagenes/LEEME.md).
"""
import os
import re
import struct
import unicodedata
import urllib.parse
import requests

REPO = os.environ.get("GITHUB_REPOSITORY") or "pedrofll/import_test"
BASE = f"https://raw.githubusercontent.com/{REPO}/main/imagenes/"
EXTENSIONES = ("png", "webp", "jpg", "jpeg")
_cache = {}


def slug_modelo(nombre: str) -> str:
    """'Samsung Galaxy S26+' -> 'samsung-galaxy-s26-plus'. Mayúsculas y símbolos no importan."""
    nombre = str(nombre or "").replace("+", " plus ")
    s = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^a-z0-9]+", "-", s).strip("-")
    return re.sub(r"-(5g|4g)$", "", s)


def _avisar_tamano(url: str, cabecera: bytes) -> None:
    if url.lower().endswith(".png") and len(cabecera) >= 24 and cabecera[:8] == b"\x89PNG\r\n\x1a\n":
        ancho, alto = struct.unpack(">II", cabecera[16:24])
        if ancho != alto or ancho < 800:
            print(f"    ⚠️ Imagen de carpeta fuera de norma ({ancho}x{alto}, se pide cuadrada de 1024x1024): {url}")


_indice = None


def _cargar_indice():
    """{slug: nombre_de_archivo} con lo que hay en imagenes/ (una sola consulta a la API de GitHub)."""
    global _indice
    if _indice is not None:
        return _indice
    _indice = {}
    try:
        hdr = {"Accept": "application/vnd.github+json"}
        tok = os.environ.get("GITHUB_TOKEN", "")
        if tok:
            hdr["Authorization"] = f"Bearer {tok}"
        r = requests.get(f"https://api.github.com/repos/{REPO}/contents/imagenes?ref=main", headers=hdr, timeout=20)
        if r.status_code == 200:
            archivos = []
            for it in r.json():
                nombre = it.get("name", "")
                base, _, ext = nombre.rpartition(".")
                if it.get("type") == "file" and ext.lower() in EXTENSIONES:
                    archivos.append((nombre, slug_modelo(base)))
            # 1.º los nombres exactos; 2.º los alias (así 'iphone-17-pro-max.png' gana a 'apple-iphone-17-pro-max.png')
            for nombre, sl in archivos:
                _indice.setdefault(sl, nombre)
            for nombre, sl in archivos:
                # 'xiaomi-poco-f9-ultra' también vale para 'poco-f9-ultra' (y igual con redmi);
                # 'apple-iphone-17e' vale para 'iphone-17e'
                if re.match(r"xiaomi-(poco|redmi)-", sl):
                    _indice.setdefault(sl[len("xiaomi-"):], nombre)
                if re.match(r"apple-iphone(-|$)", sl):
                    _indice.setdefault(sl[len("apple-"):], nombre)
                # sin guiones: 'realme-gt-8-pro' vale para 'Realme GT8 Pro' (realme-gt8-pro)
                _indice.setdefault("~" + sl.replace("-", ""), nombre)
        else:
            print(f"    ⚠️ No se pudo leer la carpeta imagenes/ (HTTP {r.status_code}); se prueba por nombre exacto.")
            _indice = None
    except Exception as e:
        print(f"    ⚠️ No se pudo leer la carpeta imagenes/: {type(e).__name__}")
        _indice = None
    return _indice


def url_imagen_carpeta(nombre: str) -> str:
    """URL de la foto propia del modelo si existe en imagenes/; '' si no."""
    slug = slug_modelo(nombre)
    if not slug:
        return ""
    if slug in _cache:
        return _cache[slug]
    res = ""
    indice = _cargar_indice()
    if indice is not None:
        archivo = indice.get(slug) or indice.get("~" + slug.replace("-", ""))
        if archivo:
            url = BASE + urllib.parse.quote(archivo)
            try:
                r = requests.get(url, stream=True, timeout=15)
                if r.status_code == 200:
                    _avisar_tamano(url, next(r.iter_content(chunk_size=64), b""))
                    res = url
                r.close()
            except Exception:
                pass
        _cache[slug] = res
        return res
    for ext in EXTENSIONES:
        url = f"{BASE}{slug}.{ext}"
        try:
            r = requests.get(url, stream=True, timeout=15)
            if r.status_code == 200:
                cabecera = next(r.iter_content(chunk_size=64), b"")
                r.close()
                _avisar_tamano(url, cabecera)
                res = url
                break
            r.close()
        except Exception:
            continue
    _cache[slug] = res
    return res
