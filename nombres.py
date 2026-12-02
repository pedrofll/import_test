"""Normalización común de nombres de móviles.

Regla: el "5G" no aparece en el nombre (hoy casi todos lo son); el "4G" sí se conserva.
Se usa en todos los scrapers, tanto para el nombre que se publica como para comparar
(duplicados / obsoletos), de modo que 'Redmi Note 17 Pro 5G' y 'Redmi Note 17 Pro' son lo mismo.
"""
import re

_RE_5G = re.compile(r"(?<![A-Za-z0-9])5\s?G(?![A-Za-z0-9])", re.I)


def quitar_5g(nombre):
    """'Samsung Galaxy A57 5G' -> 'Samsung Galaxy A57'; 'Redmi Note 17 4G' se queda igual."""
    t = str(nombre or "")
    t = _RE_5G.sub(" ", t)
    t = re.sub(r"\(\s*\)", "", t)
    return re.sub(r"\s+", " ", t).strip(" -–·,")


def clave_nombre(nombre):
    """Clave para comparar nombres: minúsculas, sin 5G, sin espacios sobrantes."""
    return re.sub(r"\s+", " ", quitar_5g(nombre).lower()).strip()
