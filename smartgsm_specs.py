#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""smartgsm_specs.py

Importa la sección "Ficha técnica" desde Smart-GSM y la guarda en la
DESCRIPCIÓN de las subcategorías de WooCommerce (product_cat).

Base Smart-GSM:
    https://www.smart-gsm.com/moviles

Ficha de un dispositivo:
    https://www.smart-gsm.com/moviles/<slug>

ENV:
    WP_URL                -> https://ofertasdemoviles.com
    WP_KEY                -> Woo consumer key
    WP_SECRET             -> Woo consumer secret
    SMARTGSM_OVERWRITE    -> 1/0 (default 0). Si 0, sólo escribe si la descripción está vacía.
    SMARTGSM_SLEEP        -> segundos de pausa entre requests a Smart-GSM (default 0.8)

Notas:
- No importamos tablets: si el nombre de la subcategoría contiene TAB o IPAD => IGNORADA.
- No queremos que se “cuele” el precio (Smart-GSM a veces lo muestra): se ignora cualquier
  fila cuyo label sea "Precio" (o empiece por "Precio").
- Mejoras de matching de slugs:
    * Si no encuentra, prueba quitando sufijos -5g/-4g.
    * Si no encuentra, prueba añadiendo -5g y/o -4g.
    * POCO/Redmi: a veces Smart-GSM los publica como "xiaomi-poco-..." / "xiaomi-redmi-...".
    * Realme: Smart-GSM los publica bajo OPPO: "oppo-realme-...".
    * OPPO Reno: Smart-GSM usa "oppo-reno-12-..." (con guión entre reno y el número).

"""

from __future__ import annotations

import html
import os
import re
import sys
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import requests
from bs4 import BeautifulSoup


# ------------------------------- Config ------------------------------------

SMARTGSM_BASE = "https://www.smart-gsm.com/moviles"
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)

# Filtrado tablets
TABLET_TOKENS = {"TAB", "IPAD"}

# Labels que NO queremos importar jamás
BANNED_LABEL_PREFIXES = (
    "precio",
)

# Para el caso "subcategoría == marca" (p.ej. Xiaomi > Xiaomi)
IGNORE_IF_EQUAL_PARENT = True


def env_bool(name: str, default: bool = False) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return str(v).strip().lower() in {"1", "true", "yes", "y", "on"}


def env_float(name: str, default: float) -> float:
    v = os.getenv(name)
    if v is None:
        return default
    try:
        return float(str(v).strip())
    except Exception:
        return default


OVERWRITE = env_bool("SMARTGSM_OVERWRITE", default=False)
SLEEP_SECONDS = env_float("SMARTGSM_SLEEP", default=0.8)

WP_URL = os.getenv("WP_URL", "").strip().rstrip("/")
WP_KEY = os.getenv("WP_KEY", "").strip()
WP_SECRET = os.getenv("WP_SECRET", "").strip()

if not WP_URL or not WP_KEY or not WP_SECRET:
    print("❌ Faltan variables de entorno WP_URL / WP_KEY / WP_SECRET")
    sys.exit(1)


# ------------------------------- Woo API -----------------------------------

class Woo:
    def __init__(self, base_url: str, key: str, secret: str, timeout: int = 40):
        self.base_url = base_url.rstrip("/")
        self.key = key
        self.secret = secret
        self.timeout = timeout

    def _url(self, path: str) -> str:
        return f"{self.base_url}/wp-json/wc/v3{path}"

    def get(self, path: str, params: Optional[dict] = None) -> requests.Response:
        params = params or {}
        params.update({"consumer_key": self.key, "consumer_secret": self.secret})
        return requests.get(
            self._url(path),
            params=params,
            timeout=self.timeout,
            headers={"User-Agent": USER_AGENT},
        )

    def put(self, path: str, json_payload: dict) -> requests.Response:
        params = {"consumer_key": self.key, "consumer_secret": self.secret}
        return requests.put(
            self._url(path),
            params=params,
            json=json_payload,
            timeout=self.timeout,
            headers={"User-Agent": USER_AGENT},
        )


def woocommerce_get_all_categories(woo: Woo) -> List[dict]:
    """Devuelve TODAS las categorías de productos de Woo (incluyendo vacías)."""
    all_items: List[dict] = []
    page = 1
    per_page = 100

    while True:
        r = woo.get("/products/categories", params={"per_page": per_page, "page": page, "hide_empty": False})
        if r.status_code != 200:
            raise RuntimeError(f"Woo GET categories error {r.status_code}: {r.text[:200]}")
        batch = r.json()
        if not batch:
            break
        all_items.extend(batch)
        if len(batch) < per_page:
            break
        page += 1

    return all_items


def woocommerce_update_category_description(woo: Woo, term_id: int, new_desc_html: str) -> None:
    r = woo.put(f"/products/categories/{term_id}", json_payload={"description": new_desc_html})
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Woo PUT term {term_id} error {r.status_code}: {r.text[:250]}")


# ----------------------------- Smart-GSM -----------------------------------

def http_get(url: str) -> Optional[str]:
    try:
        r = requests.get(
            url,
            headers={"User-Agent": USER_AGENT},
            timeout=40,
        )
        if r.status_code != 200:
            return None
        # Smart-GSM no declara charset en la cabecera: requests asumiría latin-1 y rompería los acentos.
        try:
            return r.content.decode("utf-8")
        except UnicodeDecodeError:
            return r.content.decode("utf-8", errors="replace")
    except Exception:
        return None


def extract_ficha_tecnica(html_text: str) -> Dict[str, str]:
    """Extrae la tabla de 'Ficha técnica' y devuelve dict label->value."""
    soup = BeautifulSoup(html_text, "html.parser")

    # Normalmente está en un <h2>Ficha técnica</h2> seguido de una tabla
    # pero para robustez buscamos cualquier <h2> que contenga "Ficha técnica".
    h2 = None
    for tag in soup.find_all(["h2", "h3"]):
        t = tag.get_text(" ", strip=True).lower()
        if "ficha" in t and "técnica" in t:
            h2 = tag
            break

    table = None
    if h2 is not None:
        # buscar tabla cercana
        nxt = h2.find_next("table")
        if nxt is not None:
            table = nxt

    if table is None:
        # fallback: primera tabla con "table-striped" o "table"
        table = soup.find("table", class_=re.compile(r"table"))

    if table is None:
        return {}

    specs: Dict[str, str] = {}
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) < 2:
            continue

        # Label: prioriza <strong>
        strong = tds[0].find("strong")
        if strong:
            label = strong.get_text(" ", strip=True)
        else:
            label = tds[0].get_text(" ", strip=True)

        value = tds[1].get_text(" ", strip=True)

        if not label or not value:
            continue

        # Limpieza
        label_clean = re.sub(r"\s+", " ", label).strip()
        value_clean = re.sub(r"\s+", " ", value).strip()

        # No importar precio
        l_low = label_clean.lower()
        if any(l_low.startswith(pfx) for pfx in BANNED_LABEL_PREFIXES):
            continue

        specs[label_clean] = value_clean

    return specs


SECCIONES_EXCLUIDAS = {"redes"}  # bandas 2G/3G/4G/5G y SIM: no se muestran


def _texto_valor(td) -> str:
    """Texto de la celda de valor sin los desplegables/explicaciones (details) ni flechas de comparación."""
    import copy
    td = copy.copy(td)
    for x in td.find_all(["details", "summary", "script", "style"]):
        x.decompose()
    t = re.sub(r"\s+", " ", td.get_text(" ", strip=True)).strip()
    t = re.sub(r"\s*[↑↓]+\s*$", "", t).strip()
    t = re.sub(r"\s+([,.;:)])", r"\1", t)
    t = re.sub(r"\(\s+", "(", t)
    return t


def extract_ficha_secciones(html_text: str) -> List[Tuple[str, List[Tuple[str, str]]]]:
    """Smart-GSM reparte la ficha en varias tablas (Redes, Display, Cámara, Batería...), cada una bajo
    una etiqueta de sección, dentro del bloque que sigue a <h2>Características técnicas <modelo></h2>.
    Devuelve [(sección, [(campo, valor), ...]), ...]."""
    soup = BeautifulSoup(html_text, "html.parser")

    h2 = None
    for tag in soup.find_all(["h2", "h3"]):
        t = tag.get_text(" ", strip=True).lower()
        if re.search(r"caracter[ií]sticas t[eé]cnicas", t) or ("ficha" in t and "técnica" in t):
            h2 = tag
            break

    secciones: List[Tuple[str, List[Tuple[str, str]]]] = []
    if h2 is not None:
        vistos = set()
        for el in h2.find_all_next(["table", "h2"]):
            if el.name == "h2":
                break  # fin del bloque de características técnicas
            tabla = el
            bloque = tabla.find_parent("div")
            if bloque is None or id(bloque) in vistos:
                continue
            vistos.add(id(bloque))
            nombre = ""
            for d in bloque.find_all("div", recursive=False):
                if d.find("table") is None:
                    nombre = re.sub(r"\s+", " ", d.get_text(" ", strip=True)).strip()
                    break
            if not nombre:
                et = bloque.find("div")
                if et is not None and et.find("table") is None:
                    nombre = re.sub(r"\s+", " ", et.get_text(" ", strip=True)).strip()
            if nombre.lower() in SECCIONES_EXCLUIDAS:
                continue
            filas: List[Tuple[str, str]] = []
            for tr in tabla.find_all("tr"):
                tds = tr.find_all("td")
                if len(tds) < 2:
                    continue
                strong = tds[0].find("strong")
                label = (strong or tds[0]).get_text(" ", strip=True)
                label = re.sub(r"\s+", " ", label).strip()
                value = _texto_valor(tds[1])
                if not label or not value:
                    continue
                if any(label.lower().startswith(pfx) for pfx in BANNED_LABEL_PREFIXES):
                    continue
                filas.append((label, value))
            if filas:
                secciones.append((nombre or "Ficha técnica", filas))

    if not secciones:
        # Respaldo: diseño antiguo (una sola tabla)
        plano = extract_ficha_tecnica(html_text)
        plano = {k: v for k, v in plano.items() if not re.match(r"^(2G|3G|4G|5G|SIM)\b", k.strip(), re.I)}
        if plano:
            secciones = [("Ficha técnica", list(plano.items()))]
        print(f"   ⚠️ Parser por secciones sin resultados (html={len(html_text)} bytes, tablas={len(soup.find_all('table'))})")

    resumen = extract_resumen(soup)
    if resumen:
        secciones.insert(0, ("Características principales", resumen))
    return secciones


def extract_resumen(soup) -> List[Tuple[str, str]]:
    """Bloque 'Características principales' de la cabecera de Smart-GSM (<dl id="ficha">):
    pantalla, procesador, RAM/almacenamiento, cámara, batería, expansión, sistema y grosor."""
    dl = soup.find("dl", id="ficha")
    filas: List[Tuple[str, str]] = []
    if dl is None:
        return filas
    for d in dl.find_all("div", recursive=False):
        dt, dd = d.find("dt"), d.find("dd")
        if dt is None or dd is None:
            continue
        label = (dt.get("title") or dt.get_text(" ", strip=True) or "").strip()
        value = re.sub(r"\s+", " ", dd.get_text(" ", strip=True)).strip()
        if label and value:
            filas.append((label, value))
    return filas


def build_specs_html_secciones(secciones: List[Tuple[str, List[Tuple[str, str]]]]) -> str:
    """HTML mínimo que WordPress conserva en la descripción de una categoría (solo <b> y <strong>,
    saltos de línea normales). Cada sección empieza con una línea <b>Nombre</b> y sus filas son
    <strong>Campo:</strong> valor. El tema/plugin que lo muestra puede maquetarlo a partir de eso."""
    bloques = []
    for nombre, filas in secciones:
        lineas = [f"<b>{html.escape(nombre)}</b>"]
        for k, v in filas:
            k_esc = html.escape(str(k).strip().rstrip(":"))
            v_esc = html.escape(str(v).strip())
            if k_esc and v_esc:
                lineas.append(f"<strong>{k_esc}:</strong> {v_esc}")
        if len(lineas) > 1:
            bloques.append("\n".join(lineas))
    return "\n\n".join(bloques)


def build_specs_html_table(specs: Dict[str, str]) -> str:
    """Genera HTML legible en Woo con formato `Campo: valor`.

    Antes se guardaba como tabla, pero algunos temas/plugins de WooCommerce
    renderizan las celdas sin separación visual y terminaba viéndose así:
    `Pantalla6.9...`, `ProcesadorSnapdragon...`.

    Usamos líneas independientes con `<div>` y el separador `:` dentro del
    `<strong>` para garantizar siempre: `Pantalla: 6.9...`.
    """
    if not specs:
        return ""

    lines = []
    for k, v in specs.items():
        k_esc = html.escape(str(k).strip().rstrip(":"))
        v_esc = html.escape(str(v).strip())
        if not k_esc or not v_esc:
            continue
        lines.append(f"<div><strong>{k_esc}:</strong> {v_esc}</div>")

    if not lines:
        return ""

    return (
        "<h2>Ficha técnica</h2>\n"
        "<div class=\"smartgsm-specs\">\n"
        + "\n".join(lines) + "\n"
        "</div>\n"
    )


# ------------------------------ Slug utils ---------------------------------

_slug_re_non_alnum = re.compile(r"[^a-z0-9\-]+")


def normalize_slug(s: str) -> str:
    s = s.strip().lower()
    s = s.replace("_", "-")
    s = _slug_re_non_alnum.sub("-", s)
    s = re.sub(r"-+", "-", s).strip("-")
    return s


def strip_network_suffix(slug: str) -> List[str]:
    """Devuelve [slug, slug_sin_-5g/-4g] si aplica."""
    out = [slug]
    if slug.endswith("-5g"):
        out.append(slug[:-3])
    if slug.endswith("-4g"):
        out.append(slug[:-3])
    # dedupe manteniendo orden
    seen = set()
    res = []
    for x in out:
        if x and x not in seen:
            seen.add(x)
            res.append(x)
    return res



def unique_list(items):
    """Return a de-duplicated list while preserving order.

    - Flattens one level if 'items' contains nested iterables (list/tuple/set).
    - Ignores None.
    - Keeps strings as-is.
    """
    out = []
    seen = set()

    def _add(x):
        if x is None:
            return
        if isinstance(x, (list, tuple, set)):
            for y in x:
                _add(y)
            return
        if not isinstance(x, str):
            x = str(x)
        if x and x not in seen:
            seen.add(x)
            out.append(x)

    _add(items)
    return out

def add_network_suffixes(slug: str) -> List[str]:
    """Si no tiene -5g/-4g, añade variantes con esos sufijos."""
    if slug.endswith("-5g") or slug.endswith("-4g"):
        return [slug]
    return [slug, f"{slug}-5g", f"{slug}-4g"]


def fix_oppo_reno_hyphen(slugs):
    """Smart-GSM uses 'oppo-reno-12...' (with a hyphen before the series number).

    Accepts a list of slugs (or a single slug) and returns a de-duplicated list.
    """
    if slugs is None:
        return []
    if isinstance(slugs, str):
        slugs = [slugs]

    res = []
    for slug in slugs:
        if not isinstance(slug, str):
            continue
        res.append(slug)
        m = re.match(r"^(oppo-)reno(\d)(.+)$", slug)
        if m:
            # oppo-reno12-fs -> oppo-reno-12-fs
            res.append(f"{m.group(1)}reno-{m.group(2)}{m.group(3)}")

    return unique_list(res)

def fix_honor_magic_number_hyphen(slugs):
    """Honor Magic series sometimes appears as 'honor-magic-7-pro' instead of 'honor-magic7-pro'."""
    if slugs is None:
        return []
    if isinstance(slugs, str):
        slugs = [slugs]

    res = []
    for slug in slugs:
        if not isinstance(slug, str):
            continue
        res.append(slug)
        m = re.match(r"^(honor-)magic(\d)(-.+)$", slug)
        if m:
            # honor-magic7-pro -> honor-magic-7-pro
            res.append(f"{m.group(1)}magic-{m.group(2)}{m.group(3)}")

    return unique_list(res)

def fix_samsung_slug_variants(slug: str) -> List[str]:
    out = [slug]

    # Algunos slugs internos usan 'samsung-s25-ultra' pero Smart-GSM usa 'samsung-galaxy-s25-ultra'
    if slug.startswith('samsung-s'):
        out.append(slug.replace('samsung-s', 'samsung-galaxy-s', 1))

    # Z Flip / Z Fold: Smart-GSM usa '...z-flip-6' en lugar de '...z-flip6'
    out.append(re.sub(r"(samsung-galaxy-z-(?:flip|fold))(\d)", r"\1-\2", slug))

    # Aplica también al variante galaxy-s si se generó
    if out[-1].startswith('samsung-galaxy-s'):
        out.append(re.sub(r"(samsung-galaxy-z-(?:flip|fold))(\d)", r"\1-\2", out[-1]))

    return unique_list(out)


def fix_realme_gt_number_hyphen(slug: str) -> List[str]:
    # Smart-GSM usa '...realme-gt-8...' en lugar de '...realme-gt8...'
    out = [slug]
    out.append(re.sub(r"(realme-gt)(\d)", r"\1-\2", slug))
    out.append(re.sub(r"(oppo-realme-gt)(\d)", r"\1-\2", slug))
    return unique_list(out)
def candidate_slugs(term_slug: str, term_name: str, parent_slug: str) -> List[str]:
    base = normalize_slug(term_slug)
    parent = normalize_slug(parent_slug)
    name = normalize_slug(term_name)

    slugs: List[str] = []

    # 1) base sin sufijos de red
    for s in strip_network_suffix(base):
        slugs.append(s)

    # 2) caso OPPO Reno (Smart-GSM usa 'reno-12', no 'reno12')
    slugs = fix_oppo_reno_hyphen(slugs)

    # 3) normalizaciones por marca/modelo
    if parent == 'honor' or any(s.startswith('honor-magic') for s in slugs):
        tmp: List[str] = []
        for s in slugs:
            tmp.extend(fix_honor_magic_number_hyphen(s))
        slugs = unique_list(tmp)

    if parent == 'samsung' or any('samsung-galaxy-z-' in s for s in slugs) or any(s.startswith('samsung-s') for s in slugs):
        tmp = []
        for s in slugs:
            tmp.extend(fix_samsung_slug_variants(s))
        slugs = unique_list(tmp)

    if parent == 'realme' or any('realme-gt' in s for s in slugs) or any('oppo-realme-gt' in s for s in slugs):
        tmp = []
        for s in slugs:
            tmp.extend(fix_realme_gt_number_hyphen(s))
        slugs = unique_list(tmp)

    # 4) prefijos que Smart-GSM usa en algunas marcas
    prefixed: List[str] = []
    if parent in {'poco', 'redmi'}:
        prefixed.extend([f"xiaomi-{s}" for s in slugs])
    if parent == 'realme':
        prefixed.extend([f"oppo-{s}" for s in slugs])
    if parent == 'iphone':
        # Smart-GSM publica los iPhone como 'apple-iphone-...'
        prefixed.extend([f"apple-{s}" for s in slugs])
    if parent == 'nubia':
        # Smart-GSM lista Nubia bajo ZTE
        prefixed.extend([f"zte-{s}" for s in slugs])

    slugs.extend(prefixed)

    # Reaplicar algunas normalizaciones sobre variantes prefijadas
    if parent == 'realme':
        tmp = []
        for s in slugs:
            tmp.extend(fix_realme_gt_number_hyphen(s))
        slugs = unique_list(tmp)

    # 5) añadir sufijos de red
    with_net = []
    for s in slugs:
        with_net.extend(add_network_suffixes(s))
    slugs = unique_list(with_net)

    # 6) Samsung FE suele llevar -5g
    if parent == 'samsung' and 'fe' in base:
        slugs.append(f"{strip_network_suffix(base)[0]}-5g")

    # 7) Si el nombre ya contiene 4G/5G, intentar ambas variantes
    if re.search(r"\b5g\b", term_name, re.IGNORECASE):
        slugs.append(f"{strip_network_suffix(base)[0]}-5g")
    if re.search(r"\b4g\b", term_name, re.IGNORECASE):
        slugs.append(f"{strip_network_suffix(base)[0]}-4g")

    # 8) Excepción: POCO F* Pro donde Smart-GSM a veces omite 'pro' en la URL
    if parent == 'poco':
        m = re.match(r"^f(\d+)-pro$", base)
        if base == 'f8-pro' or m:
            num = '8' if base == 'f8-pro' else m.group(1)
            slugs.extend([
                f"xiaomi-poco-f{num}",
                f"xiaomi-poco-f{num}-5g",
                f"xiaomi-poco-f{num}-4g",
            ])

    # 9) dedupe final
    res = unique_list(slugs)
    return res



def build_smartgsm_url(slug: str) -> str:
    return f"{SMARTGSM_BASE}/{slug}"


def fetch_specs_for_candidates(slugs: List[str]) -> Tuple[Optional[str], List[Tuple[str, List[Tuple[str, str]]]], List[str]]:
    """Intenta varios slugs hasta que encuentra ficha válida.

    Returns:
        (url_encontrada, secciones, slugs_probados)
    """
    tried: List[str] = []
    for s in slugs:
        tried.append(s)
        url = build_smartgsm_url(s)
        html_text = http_get(url)
        if not html_text:
            time.sleep(SLEEP_SECONDS)
            continue

        secciones = extract_ficha_secciones(html_text)
        # Consideramos válido si hay al menos 4 campos en total (evita falsas coincidencias)
        if sum(len(f) for _, f in secciones) >= 4:
            return url, secciones, tried

        time.sleep(SLEEP_SECONDS)

    return None, [], tried


# ----------------------------- Main logic ----------------------------------


def is_tablet(name: str) -> bool:
    n = name.upper()
    return any(tok in n for tok in TABLET_TOKENS)


def build_parent_map(categories: List[dict]) -> Dict[int, dict]:
    return {int(c["id"]): c for c in categories}


def main() -> int:
    woo = Woo(WP_URL, WP_KEY, WP_SECRET)

    hoy_fmt = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print("============================================================")
    print(f"📡 SMART-GSM → Woo (Subcategorías) ({hoy_fmt})")
    print("============================================================")
    print(f"Overwrite descripción existente: {OVERWRITE}")
    print(f"Pausa entre requests: {SLEEP_SECONDS}s")
    print(f"Base Smart-GSM: {SMARTGSM_BASE}")
    print("============================================================")

    categories = woocommerce_get_all_categories(woo)
    parent_map = build_parent_map(categories)

    # Subcategorías = categorías con parent != 0
    subcats = [c for c in categories if int(c.get("parent") or 0) != 0]
    print(f"📦 Subcategorías detectadas: {len(subcats)}")

    summary_actualizadas: List[dict] = []
    summary_no_encontradas: List[dict] = []
    summary_ignoradas: List[dict] = []
    summary_errores: List[dict] = []

    for term in subcats:
        term_id = int(term["id"])
        name = (term.get("name") or "").strip()
        slug = (term.get("slug") or "").strip()
        parent_id = int(term.get("parent") or 0)
        parent_term = parent_map.get(parent_id, {})
        parent_slug = (parent_term.get("slug") or "").strip()
        parent_name = (parent_term.get("name") or "").strip()

        # Ignorar tablets
        if is_tablet(name):
            summary_ignoradas.append({"nombre": name, "id": term_id, "motivo": "tablet"})
            continue

        # Ignorar subcategorías que son igual a la marca (p.ej. Xiaomi > Xiaomi)
        if IGNORE_IF_EQUAL_PARENT:
            if normalize_slug(name) == normalize_slug(parent_name) or normalize_slug(slug) == normalize_slug(parent_slug):
                summary_ignoradas.append({"nombre": name, "id": term_id, "motivo": "subcategoría == marca"})
                continue

        current_desc = (term.get("description") or "").strip()
        # Las descripciones del formato antiguo (solo la primera tabla, sin secciones <b>) se rehacen solas.
        formato_nuevo = current_desc.count("<b>") >= 3 and "<b>Redes</b>" not in current_desc
        if current_desc and formato_nuevo and not OVERWRITE:
            # ya hay descripción completa, no sobreescribimos
            continue

        print("------------------------------------------------------------")
        print(f"📁 Subcategoría: {name} (ID: {term_id})")
        print(f"   slug: {slug} | parent_slug: {parent_slug}")

        cands = candidate_slugs(slug, name, parent_slug)

        url, secciones, tried = fetch_specs_for_candidates(cands)

        if not url:
            print(f"   ❌ NO ENCONTRADA ficha en Smart-GSM con slugs: {tried[:8]}{' ...' if len(tried) > 8 else ''}")
            summary_no_encontradas.append({"nombre": name, "id": term_id, "slug": slug, "slugs_probados": tried})
            continue

        print(f"   ✅ Ficha encontrada: {url}")
        n_campos = sum(len(f) for _, f in secciones)
        print(f"   🔎 Secciones: {len(secciones)} | Campos extraídos: {n_campos}")

        # Log de algunos campos (sin saturar)
        shown = 0
        for nombre_sec, filas in secciones:
            for k, v in filas:
                if shown >= 10:
                    break
                print(f"      - [{nombre_sec}] {k}: {v}")
                shown += 1

        new_html = build_specs_html_secciones(secciones)
        if not new_html:
            print("   ⚠️ No se generó HTML (sin datos).")
            summary_no_encontradas.append({"nombre": name, "id": term_id, "slug": slug, "slugs_probados": tried})
            continue

        try:
            woocommerce_update_category_description(woo, term_id, new_html)
            print("   💾 DESCRIPCIÓN actualizada en Woo ✅")
            summary_actualizadas.append({"nombre": name, "id": term_id, "campos": n_campos, "url": url})
        except Exception as e:
            print(f"   ❌ ERROR actualizando en Woo: {e}")
            summary_errores.append({"nombre": name, "id": term_id, "error": str(e)})

        time.sleep(SLEEP_SECONDS)

    # Resumen
    hoy_fmt = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print("\n============================================================")
    print(f"📋 RESUMEN DE EJECUCIÓN ({hoy_fmt})")
    print("============================================================")

    print(f"a) SUBCATEGORÍAS ACTUALIZADAS: {len(summary_actualizadas)}")
    for item in summary_actualizadas[:300]:
        print(f"- {item['nombre']} (ID: {item['id']}): {item['campos']} campos")

    print(f"b) SUBCATEGORÍAS NO ENCONTRADAS EN SMART-GSM: {len(summary_no_encontradas)}")
    for item in summary_no_encontradas[:300]:
        print(f"- {item['nombre']} (ID: {item['id']}) slug='{item['slug']}'")

    print(f"c) SUBCATEGORÍAS IGNORADAS: {len(summary_ignoradas)}")
    for item in summary_ignoradas[:300]:
        print(f"- {item['nombre']} (ID: {item['id']}): {item['motivo']}")

    print(f"d) ERRORES ACTUALIZANDO EN WOO: {len(summary_errores)}")
    for item in summary_errores[:50]:
        print(f"- {item['nombre']} (ID: {item['id']}): {item['error']}")

    print("============================================================")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
