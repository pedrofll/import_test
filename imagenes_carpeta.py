"""Fotos propias de los móviles, guardadas en la carpeta imagenes/ del repositorio.

Nombre del archivo: modelo en minúsculas con guiones, sin 5G/4G final. Ej.: poco-x8s.png, realme-p4-lite.png
Formato recomendado: PNG cuadrado de 1024 x 1024 con fondo transparente (ver imagenes/LEEME.md).
"""
import os
import re
import struct
import unicodedata
import requests

REPO = os.environ.get("GITHUB_REPOSITORY") or "pedrofll/import_test"
BASE = f"https://raw.githubusercontent.com/{REPO}/main/imagenes/"
EXTENSIONES = ("png", "webp", "jpg", "jpeg")
_cache = {}


def slug_modelo(nombre: str) -> str:
    s = unicodedata.normalize("NFKD", str(nombre or "")).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^a-z0-9]+", "-", s).strip("-")
    return re.sub(r"-(5g|4g)$", "", s)


def _avisar_tamano(url: str, cabecera: bytes) -> None:
    if url.lower().endswith(".png") and len(cabecera) >= 24 and cabecera[:8] == b"\x89PNG\r\n\x1a\n":
        ancho, alto = struct.unpack(">II", cabecera[16:24])
        if ancho != alto or ancho < 800:
            print(f"    ⚠️ Imagen de carpeta fuera de norma ({ancho}x{alto}, se pide cuadrada de 1024x1024): {url}")


def url_imagen_carpeta(nombre: str) -> str:
    """URL de la foto propia del modelo si existe en imagenes/; '' si no."""
    slug = slug_modelo(nombre)
    if not slug:
        return ""
    if slug in _cache:
        return _cache[slug]
    res = ""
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
