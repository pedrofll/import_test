"""Normalización común de nombres de móviles.

Regla: sin "Xiaomi" delante de Redmi/Poco, sin "Apple" delante de iPhone (y siempre "iPhone"); el "5G" no aparece en el nombre (hoy casi todos lo son); el "4G" sí se conserva.
Se usa en todos los scrapers, tanto para el nombre que se publica como para comparar
(duplicados / obsoletos), de modo que 'Redmi Note 17 Pro 5G' y 'Redmi Note 17 Pro' son lo mismo.
"""
import re

_RE_5G = re.compile(r"(?<![A-Za-z0-9])5\s?G(?![A-Za-z0-9])", re.I)


_ORIGINALES = {}


def nombre_original(nombre_limpio):
    """Nombre tal como venía de la tienda (con 5G) para un nombre ya limpio; si no se vio, el mismo."""
    return _ORIGINALES.get(str(nombre_limpio or ""), str(nombre_limpio or ""))


def quitar_5g(nombre):
    """'Samsung Galaxy A57 5G' -> 'Samsung Galaxy A57'; 'Redmi Note 17 4G' se queda igual."""
    t = str(nombre or "")
    t = _RE_5G.sub(" ", t)
    t = re.sub(r"\(\s*\)", "", t)
    limpio = re.sub(r"\s+", " ", t).strip(" -–·,")
    # 'Xiaomi Redmi ...' / 'Xiaomi Poco ...' -> 'Redmi ...' / 'Poco ...'
    limpio = re.sub(r"^xiaomi\s+(?=redmi\b|poco\b)", "", limpio, flags=re.I)
    # 'Apple Iphone 17E' / 'Iphone 17 Pro' -> 'iPhone 17E' / 'iPhone 17 Pro' (una sola categoría: iPhone)
    limpio = re.sub(r"^apple\s+(?=iphone\b)", "", limpio, flags=re.I)
    limpio = re.sub(r"\biphone\b", "iPhone", limpio, flags=re.I)
    if limpio and limpio != str(nombre or "").strip():
        _ORIGINALES[limpio] = str(nombre).strip()
    return limpio


def clave_nombre(nombre):
    """Clave para comparar nombres: minúsculas, sin 5G, sin espacios sobrantes."""
    return re.sub(r"\s+", " ", quitar_5g(nombre).lower()).strip()


# Marcas/productos que no se quieren importar (el nombre se compara sin mayúsculas, por palabra completa).
EXCLUIDOS = ("dreame",)


def es_excluido(nombre):
    """True si el nombre es de un producto que no queremos (p. ej. 'Dreame E1')."""
    t = str(nombre or "").lower()
    return any(re.search(r"(?<![a-z0-9])" + re.escape(x) + r"(?![a-z0-9])", t) for x in EXCLUIDOS)
