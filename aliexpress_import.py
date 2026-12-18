"""Importador de AliExpress con la API oficial de afiliados -> WooCommerce.

Modo por defecto: ENSAYO (no escribe nada en la web, solo cuenta lo que haría).
Para publicar de verdad: ALI_MODO=publicar

Reglas de seguridad:
- Solo toca productos con importado_de = "AliExpress API". Los de otros importadores (Chinabay, Telegram, etc.)
  no se modifican ni se retiran.
- Si el mismo artículo de AliExpress (mismo ID en el enlace) ya está en la web por otro importador, no se duplica.
- Máximo ALI_MAX_CREAR productos nuevos por ejecución (por defecto 15), para no llenar Telegram/Facebook de golpe.
- Los productos que dejan de aparecer van a la papelera (reversible), solo si la lectura de hoy parece completa.
"""
import os
import re
import time
from datetime import datetime

import requests

import aliexpress_api as ali
import aliexpress_ficha as ficha
import ofertas_unificadas as ou
import phonehouse as ph          # reutiliza WooCommerce, categorías, imágenes y el acortador
from nombres import nombre_original
from imagenes_carpeta import url_imagen_carpeta

wcapi = ph.wcapi

MODO_PUBLICAR = (os.environ.get("ALI_MODO", "ensayo").strip().lower() == "publicar")
MAX_CREAR = int(os.environ.get("ALI_MAX_CREAR", "15") or 15)

FUENTE = "AliExpress"
ID_IMPORTACION = "AliExpress API"
FUENTE_EXCEL = (os.environ.get("ALI_FUENTE", "api").strip().lower() == "excel")   # excel = archivos del portal (precio real)
MAX_FICHAS = int(os.environ.get("ALI_MAX_FICHAS", "40") or 40)   # fichas que se abren por ejecución
ENVIADO_DESDE = "España"            # mismo criterio que Tel_china.py para AliExpress (búsqueda con envío a España)
ENVIADO_DESDE_TG = "🇪🇸 España"

_RE_ITEM = re.compile(r"/item/(\d+)")
AJENOS_CLAVE = {}


def _id_item(url: str) -> str:
    m = _RE_ITEM.search(url or "")
    return m.group(1) if m else ""


def _a_registro(v: dict) -> dict:
    """Producto de la API -> registro con el mismo formato que usan los demás importadores."""
    precio = int(round(v["precio"]))
    orig = int(round(v["orig"])) if v["orig"] else precio
    if orig < precio:
        orig = precio
    titulo = v.get("titulo") or ""
    version = "Europea" if re.search(r"versi[oó]n\s+(europea|ue|eu|eea)|\bEEA\b|\bEU\s+version", titulo, flags=re.I) else "Global"
    ram = int(v.get("ram") or 0)
    cap = int(v.get("cap") or 0)
    return {
        "nombre": v["nombre"],
        "memoria": f"{ram}GB" if ram else "",
        "capacidad": ("1TB" if cap >= 1024 else f"{cap}GB") if cap else "",
        "precio_actual": precio,
        "precio_original": orig,
        "img": v.get("imagen") or "",
        "url_imp": v["url"],                 # ficha limpia https://es.aliexpress.com/item/<id>.html
        "url_afiliado": v["enlace"],         # enlace de la API con mi tracking_id
        "fecha": datetime.now().strftime("%d/%m/%Y"),
        "version": version,
        "tienda": v.get("tienda") or "",
        "ventas": v.get("ventas"),
        "id_item": v["id"],
    }


_SMARTGSM_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
}
_SMARTGSM_CACHE = {}
_RAMS_VALIDAS = {3, 4, 6, 8, 12, 16, 18, 24}
_ROMS_VALIDAS = {64, 128, 256, 512, 1024}


def _min_gb_desde_texto(texto: str, validas: set):
    vals = []
    for m in re.finditer(r"(\d+)\s*(TB|GB)?", texto or "", re.I):
        n = int(m.group(1))
        u = (m.group(2) or "").upper()
        gb = n * 1024 if u == "TB" else n
        if gb in validas:
            vals.append(gb)
    return min(vals) if vals else None


def _slugs_smartgsm(nombre: str) -> list:
    base = re.sub(r"[^a-z0-9]+", "-", str(nombre or "").lower().replace("+", "-plus")).strip("-")
    if not base:
        return []
    parent = base.split("-")[0]
    cands = [base]
    if base.endswith(("-5g", "-4g")):
        cands.append(base[:-3])
    extra = []
    for s in cands:
        m = re.match(r"^(oppo-)reno(\d)(.+)$", s)
        if m:
            extra.append(f"{m.group(1)}reno-{m.group(2)}{m.group(3)}")
        m = re.match(r"^(honor-)magic(\d)(-.+)$", s)
        if m:
            extra.append(f"{m.group(1)}magic-{m.group(2)}{m.group(3)}")
        extra.append(re.sub(r"(samsung-galaxy-z-(?:flip|fold))(\d)", r"\1-\2", s))
        extra.append(re.sub(r"(realme-gt)(\d)", r"\1-\2", s))
    cands.extend(extra)

    prefixed = []
    for s in cands:
        if parent in ("poco", "redmi"):
            prefixed.append("xiaomi-" + s)
        elif parent == "realme":
            prefixed.append("oppo-" + s)
        elif parent == "iphone":
            prefixed.append("apple-" + s)
    cands.extend(prefixed)

    with_net = []
    for s in cands:
        with_net.append(s)
        if not s.endswith(("-5g", "-4g")):
            with_net.append(s + "-5g")
            with_net.append(s + "-4g")
    # Excepción Smart-GSM: Poco F8 Pro publicado como xiaomi-poco-f8-5g
    if parent == "poco":
        m = re.match(r"^poco-f(\d+)-pro$", base)
        if m:
            num = m.group(1)
            with_net.extend([f"xiaomi-poco-f{num}-5g", f"xiaomi-poco-f{num}"])
    return list(dict.fromkeys(s for s in with_net if s))


def smartgsm_variante_minima(nombre: str) -> tuple:
    """Consulta Smart-GSM para obtener la (ram_min, cap_min) en GB publicada para un modelo.
    Devuelve (int, int) o (None, None) si no se encuentra."""
    clave = re.sub(r"\s+", " ", str(nombre or "").strip().lower())
    if clave in _SMARTGSM_CACHE:
        return _SMARTGSM_CACHE[clave]

    for slug in _slugs_smartgsm(nombre):
        try:
            r = requests.get(f"https://www.smart-gsm.com/moviles/{slug}", headers=_SMARTGSM_HEADERS, timeout=15)
        except Exception:
            continue
        if r.status_code != 200:
            continue
        txt = r.content.decode("utf-8", errors="replace")
        ram_s = rom_s = ""
        for m in re.finditer(r"<tr[^>]*>(.*?)</tr>", txt, re.S):
            row = re.sub(r"<details.*?</details>", "", m.group(1), flags=re.S)
            cells = [
                re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", c)).strip()
                for c in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", row, re.S)
            ]
            if len(cells) < 2:
                continue
            kl = cells[0].lower()
            if kl in ("ram", "memoria ram") and not ram_s:
                ram_s = cells[1]
            if kl in ("almacenamiento", "memoria interna") and not rom_s:
                rom_s = cells[1]
        ram_min = _min_gb_desde_texto(ram_s, _RAMS_VALIDAS)
        cap_min = _min_gb_desde_texto(rom_s, _ROMS_VALIDAS)
        if ram_min and cap_min:
            _SMARTGSM_CACHE[clave] = (ram_min, cap_min)
            return ram_min, cap_min
        time.sleep(0.2)

    _SMARTGSM_CACHE[clave] = (None, None)
    return None, None


def _indexar_variante_base(productos_wc: list) -> dict:
    """Devuelve {clave_modelo: (kv_base, producto_base)} para productos publicados,
    eligiendo siempre la variante de menor RAM y capacidad de cada modelo."""
    por_var = ou.indexar_catalogo_por_variante(productos_wc)
    por_modelo = {}
    for kv, prod in por_var.items():
        if prod.get("status") != "publish":
            continue
        km, ram_s, cap_s = kv
        try:
            orden = (int(ram_s), int(cap_s), int(prod.get("id") or 0))
        except ValueError:
            continue
        prev = por_modelo.get(km)
        if prev is None or orden < prev[0]:
            por_modelo[km] = (orden, kv, prod)
    return {km: (kv, prod) for km, (_, kv, prod) in por_modelo.items()}


def cargar_productos_web():
    """Todos los productos de la web: (propios de este importador, ids de AliExpress que ya existen por otra vía)."""
    propios, ajenos = [], {}
    global AJENOS_CLAVE
    AJENOS_CLAVE = {}
    page = 1
    while True:
        res = wcapi.get("products", params={"per_page": 100, "page": page, "status": "any"}).json()
        if not res or isinstance(res, dict):
            break
        for p in res:
            meta = {m["key"]: str(m.get("value", "")) for m in p.get("meta_data", [])}
            item = _id_item(meta.get("enlace_de_compra_importado", "")) or _id_item(meta.get("url_importada_sin_afiliado", ""))
            if meta.get("importado_de", "").strip() == ID_IMPORTACION:
                propios.append({"id": p["id"], "nombre": p.get("name", ""), "meta": meta,
                                "tiene_foto": bool(p.get("images")), "item": item})
            else:
                if item:
                    ajenos[item] = {"id": p["id"], "nombre": p.get("name", ""), "importado_de": meta.get("importado_de", "")}
                clave = (meta.get("nombre_movil_final", p.get("name", "")).strip().lower(), meta.get("memoria", ""), meta.get("capacidad", ""))
                try:
                    _pr = int(float(meta.get("precio_actual", 0) or 0))
                except Exception:
                    _pr = 0
                AJENOS_CLAVE.setdefault(clave, []).append((meta.get("fuente", "") or meta.get("importado_de", ""), _pr))
        if len(res) < 100:
            break
        page += 1
    return propios, ajenos


def main():
    print(f"=== IMPORTADOR ALIEXPRESS API — modo {'PUBLICAR' if MODO_PUBLICAR else 'ENSAYO (no escribe nada)'} ===", flush=True)
    sin_ram_raw = {}
    if FUENTE_EXCEL:
        import aliexpress_excel
        vistos = aliexpress_excel.cargar_excel()
        buenos, descartes = ali.filtrar(vistos)
        sin_ram_raw = ali.filtrar_sin_ram(vistos)
    else:
        buenos, descartes = ali.obtener_productos()
    remotos = [_a_registro(v) for v in buenos.values()]
    remotos_sin_ram = [_a_registro(v) for v in sin_ram_raw.values()]
    remotos_sin_ram.sort(key=lambda r: (-(int(r["ventas"] or 0)), r["nombre"]))
    # Los más vendidos primero (el tope por ejecución se queda con los mejores)
    remotos.sort(key=lambda r: (-(int(r["ventas"] or 0)), r["nombre"]))
    # Enlaces de afiliado cortos con la API de generación de enlaces; si falla se usa el largo de la búsqueda
    cortos = {} if FUENTE_EXCEL else ali.generar_enlaces([r["url_imp"] for r in remotos])   # el Excel ya trae el enlace corto
    print(f"🔗 Enlaces cortos generados por la API: {len(cortos)} de {len(remotos)}", flush=True)
    for r in remotos:
        if cortos.get(r["url_imp"]):
            r["url_afiliado"] = cortos[r["url_imp"]]
    print(f"\n📦 Productos válidos de la API: {len(remotos)}", flush=True)
    for motivo, lst in sorted(descartes.items(), key=lambda x: -len(x[1])):
        print(f"   ❌ {motivo}: {len(lst)}", flush=True)

    locales_wc = ou.cargar_catalogo_wc(wcapi)
    if locales_wc is None:
        print("❌ No se pudo leer WooCommerce. No se crea, actualiza ni retira nada.", flush=True)
        return
    idx_variantes = ou.indexar_catalogo_por_variante(locales_wc)
    idx_base = _indexar_variante_base(locales_wc)
    propios = ou.productos_con_origen(locales_wc, "aliexpress")
    origen_urls = {"aliexpress": ID_IMPORTACION}
    print(f"📦 En la web: {len(locales_wc)} productos totales | {len(propios)} con oferta de '{ID_IMPORTACION}'", flush=True)
    if remotos_sin_ram:
        print(f"🔎 Candidatos sin RAM/ROM en el Excel para variante base existente: {len(remotos_sin_ram)} modelos", flush=True)

    # Deduplicar remotos por variante (modelo + memoria + capacidad): si hay varios anuncios, se queda el más barato.
    remotos_por_var = {}
    for r in remotos:
        kv = ou.clave_variante(r["nombre"], r["memoria"], r["capacidad"])
        prev = remotos_por_var.get(kv)
        if prev is None or ou.precio_num(r["precio_actual"]) < ou.precio_num(prev["precio_actual"]):
            remotos_por_var[kv] = r

    creados, actualizados, ignorados, ya_existen, saltados_tope, fallidos, precio_raro = [], [], [], [], [], [], []
    fusionados_base, creados_smartgsm, sin_ram_sin_ficha = [], [], []
    vistos_ids = set()
    rechazados_ficha, fichas_abiertas, ilegibles_seguidas = [], [0], [0]

    def verificar(r):
        """True si el precio de la ficha real cuadra con el de la API y el envío es desde España."""
        if FUENTE_EXCEL:      # el precio del Excel del portal ya es el de la ficha: no hace falta abrirla (da captcha)
            return True
        if fichas_abiertas[0] >= MAX_FICHAS:
            rechazados_ficha.append((r['nombre'], 'tope de fichas por ejecución alcanzado'))
            return False
        if ilegibles_seguidas[0] >= 3:
            rechazados_ficha.append((r['nombre'], 'comprobación no disponible: 3 fichas seguidas sin poder leerse'))
            return False
        fichas_abiertas[0] += 1
        c = ficha.comprobar(r['id_item'], r['precio_actual'])
        print(f"   🔎 ficha: precio {c['precio_ficha']}€ | envío desde {c['origen']} | {'OK' if c['ok'] else 'RECHAZADO: ' + c['motivo']}", flush=True)
        ilegibles_seguidas[0] = 0 if c.get('legible', True) else ilegibles_seguidas[0] + 1
        if c['ok'] and c['origen'] and 'espa' not in c['origen'].lower():
            c = dict(c, ok=False, motivo=f"envío desde {c['origen']} (no España)")
            print(f"   ⛔ {c['motivo']}", flush=True)
        if not c['ok']:
            rechazados_ficha.append((r['nombre'], c['motivo'] + f" | {r['url_imp']}"))
        return c['ok']
    cache_categorias = ph.obtener_todas_las_categorias() if MODO_PUBLICAR else []

    def crear_producto_nuevo(r: dict, kv_reg: tuple, nota_origen: str = "") -> bool:
        """Crea un producto nuevo en WooCommerce a partir de `r` (con memoria y capacidad ya resueltas)."""
        if len(creados) >= MAX_CREAR:
            saltados_tope.append(r["nombre"])
            return False

        url_afiliado = r["url_afiliado"]
        url_oferta = ph.acortar_url(url_afiliado) if MODO_PUBLICAR else "(se acortaría con is.gd)"
        suf = f" [{nota_origen}]" if nota_origen else ""
        print("-" * 60, flush=True)
        print(f"🆕 {'CREANDO' if MODO_PUBLICAR else 'CREARÍA'}{suf}: {r['nombre']} | {r['memoria']}/{r['capacidad']} | "
              f"{r['precio_actual']}€ (antes {r['precio_original']}€) | {r['version']} | ventas {r['ventas']} | {r['tienda']}", flush=True)
        print(f"   ficha:    {r['url_imp']}", flush=True)
        print(f"   afiliado: {url_afiliado}", flush=True)
        print(f"   oferta:   {url_oferta}", flush=True)
        print(f"   imagen:   {r['img']}", flush=True)

        if not verificar(r):
            print("   ⛔ NO SE CREA: no supera la comprobación de la ficha", flush=True)
            return False

        if not MODO_PUBLICAR:
            creados.append(r["nombre"])
            return True

        oferta_nueva = {
            "tienda": FUENTE,
            "precio": r["precio_actual"],
            "precio_anterior": r["precio_original"],
            "cupon": "OFERTA PROMO",
            "url_oferta": url_oferta,
            "url_venta_larga": url_afiliado,
            "enlace_importado": r["url_imp"],
            "url_limpia": r["url_imp"],
            "enviado_desde": ENVIADO_DESDE,
            "version": r["version"],
        }

        id_padre, id_hijo = ph.resolver_jerarquia(r["nombre"], cache_categorias)
        img_subcat = ph.obtener_imagen_categoria(cache_categorias, id_hijo)
        if (not img_subcat) and r.get("img"):
            ph.actualizar_imagen_categoria(cache_categorias, id_hijo, r["img"])
        img_carpeta = url_imagen_carpeta(r["nombre"]) or ""
        if img_carpeta:
            r["img"] = img_carpeta
        data = {
            "name": r["nombre"],
            "type": "simple",
            "status": "publish",
            "regular_price": str(r["precio_original"]),
            "sale_price": str(r["precio_actual"]),
            "categories": [{"id": id_padre}, {"id": id_hijo}] if id_hijo else ([{"id": id_padre}] if id_padre else []),
            "images": ph.imagenes_producto(cache_categorias, id_hijo, r, img_carpeta),
            "meta_data": [
                {"key": "_odm_nombre_original", "value": nombre_original(r["nombre"])},
                {"key": "nombre_movil_final", "value": r["nombre"]},
                {"key": "importado_de", "value": ID_IMPORTACION},
                {"key": "fecha", "value": r["fecha"]},
                {"key": "memoria", "value": r["memoria"]},
                {"key": "capacidad", "value": r["capacidad"]},
                {"key": "fuente", "value": FUENTE},
                {"key": "precio_actual", "value": str(r["precio_actual"])},
                {"key": "precio_original", "value": str(r["precio_original"])},
                {"key": "codigo_de_descuento", "value": "OFERTA PROMO"},
                {"key": "enviado_desde", "value": ENVIADO_DESDE},
                {"key": "enviado_desde_tg", "value": ENVIADO_DESDE_TG},
                {"key": "enlace_de_compra_importado", "value": r["url_imp"]},
                {"key": "url_importada_sin_afiliado", "value": r["url_imp"]},
                {"key": "url_sin_acortar_con_mi_afiliado", "value": url_afiliado},
                {"key": "url_oferta", "value": url_oferta},
                {"key": "imagen_producto", "value": r.get("img", "")},
                {"key": "version", "value": r["version"]},
            ] + ou.meta_inicial_ofertas("aliexpress", [oferta_nueva], origen_urls=origen_urls),
        }
        for intento in range(1, 4):
            res = wcapi.post("products", data)
            if res.status_code in (200, 201):
                prod = res.json()
                vistos_ids.add(prod.get("id"))
                idx_variantes[kv_reg] = prod
                idx_base.setdefault(kv_reg[0], (kv_reg, prod))
                creados.append(r["nombre"])
                print(f"✅ CREADO -> ID: {prod.get('id')}", flush=True)
                try:
                    corta = ph.acortar_url(prod.get("permalink", ""))
                    if corta:
                        wcapi.put(f"products/{prod.get('id')}", {"meta_data": [{"key": "url_post_acortada", "value": corta}]})
                except Exception:
                    pass
                return True
            print(f"⚠️ Woo error {res.status_code}: {(res.text or '')[:200]}", flush=True)
            time.sleep(10)
        fallidos.append(r["nombre"])
        return False

    for kv, r in remotos_por_var.items():
        try:
            match = idx_variantes.get(kv)
            if match:
                vistos_ids.add(match["id"])
                por_org_prev = ou.leer_ofertas_por_origen(match)
                # Comprobar sensatez del precio frente a otras tiendas del mismo producto
                otros_precios = sorted(
                    ou.precio_num(o.get("precio"))
                    for org_k, lst_o in por_org_prev.items()
                    if org_k != "aliexpress"
                    for o in lst_o
                    if ou.precio_num(o.get("precio")) < float("inf")
                )
                if otros_precios:
                    _ref = otros_precios[len(otros_precios) // 2]
                    if r["precio_actual"] > _ref * ali.RATIO_CARO or r["precio_actual"] < _ref * ali.RATIO_BARATO:
                        print(f"   ⛔ NO SE FUSIONA ({r['nombre']}): precio {r['precio_actual']}€ muy distinto al de las demás tiendas ({int(_ref)}€)", flush=True)
                        precio_raro.append((r["nombre"], r["precio_actual"], int(_ref)))
                        continue

                ali_prev = por_org_prev.get("aliexpress") or []
                p_prev_ali = ou.precio_num(ali_prev[0].get("precio")) if ali_prev else float("inf")
                url_afiliado = r["url_afiliado"]

                # Reutilizar enlace acortado previo si url_venta_larga no cambió
                url_oferta = url_afiliado
                if ali_prev and str(ali_prev[0].get("url_venta_larga", "")).strip() == url_afiliado and str(ali_prev[0].get("url_oferta", "")).startswith("https://is.gd/"):
                    url_oferta = ali_prev[0]["url_oferta"]
                elif MODO_PUBLICAR:
                    url_oferta = ph.acortar_url(url_afiliado)

                oferta = {
                    "tienda": FUENTE,
                    "precio": r["precio_actual"],
                    "precio_anterior": r["precio_original"],
                    "cupon": "OFERTA PROMO",
                    "url_oferta": url_oferta,
                    "url_venta_larga": url_afiliado,
                    "enlace_importado": r["url_imp"],
                    "url_limpia": r["url_imp"],
                    "enviado_desde": ENVIADO_DESDE,
                    "version": r["version"],
                }

                extra_fields = {}
                extra_meta = []
                meta_m = {m.get("key"): str(m.get("value", "")) for m in (match.get("meta_data") or []) if isinstance(m, dict)}
                img_nueva = url_imagen_carpeta(r["nombre"]) or ""
                if img_nueva and (meta_m.get("imagen_producto", "") != img_nueva or not match.get("images")):
                    extra_fields["images"] = [{"src": img_nueva}]
                    extra_meta.append({"key": "imagen_producto", "value": img_nueva})

                # Verificar ficha solo si es oferta nueva de AliExpress o cambió el precio
                if abs(r["precio_actual"] - p_prev_ali) >= 0.5 and not verificar(r):
                    print(f"   ⛔ NO SE FUSIONA ({r['nombre']}): el precio no se pudo confirmar en la ficha", flush=True)
                    continue

                estado, cambios = ou.fusionar_origen_en_producto(
                    wcapi,
                    match,
                    "aliexpress",
                    [oferta],
                    origen_urls=origen_urls,
                    extra_fields=extra_fields,
                    extra_meta=extra_meta,
                    dry_run=(not MODO_PUBLICAR),
                )
                if estado == "sin_cambios":
                    ignorados.append(r["nombre"])
                elif estado == "actualizado":
                    print(f"🔄 {'FUSIONADO/ACTUALIZADO' if MODO_PUBLICAR else 'FUSIONARÍA'}: {match.get('name', r['nombre'])} (ID {match['id']}) ({', '.join(cambios)})", flush=True)
                    actualizados.append((r["nombre"], cambios))
                else:
                    fallidos.append(r["nombre"])
                continue

            # --- producto nuevo ---
            crear_producto_nuevo(r, kv)
        except Exception as e:
            fallidos.append(r.get("nombre", "?"))
            print(f"❌ ERROR en {r.get('nombre','?')}: {e}", flush=True)

    # --- FASE 1b (solo Excel): anuncios sin RAM/ROM en el título ---
    # 1) Si el modelo YA existe en la web -> fusionar con su variante base existente (nunca duplica variante).
    # 2) Si el modelo NO existe aún en la web -> consultar Smart-GSM para obtener su RAM y capacidad mínimas reales y crearlo.
    for r in remotos_sin_ram:
        try:
            km = ou.clave_variante(r["nombre"], "8", "256")[0]
            base = idx_base.get(km)
            if not base:
                sg_ram, sg_cap = smartgsm_variante_minima(r["nombre"])
                if not sg_ram or not sg_cap:
                    sin_ram_sin_ficha.append(r["nombre"])
                    print(f"   ⏭️ Sin RAM y sin ficha en Smart-GSM: {r['nombre']} ({r['precio_actual']}€)", flush=True)
                    continue
                r_nuevo = dict(r)
                r_nuevo["memoria"] = f"{sg_ram}GB"
                r_nuevo["capacidad"] = "1TB" if sg_cap >= 1024 else f"{sg_cap}GB"
                kv_nuevo = ou.clave_variante(r_nuevo["nombre"], r_nuevo["memoria"], r_nuevo["capacidad"])
                if kv_nuevo in idx_variantes:
                    continue
                if crear_producto_nuevo(r_nuevo, kv_nuevo, nota_origen=f"Smart-GSM min {r_nuevo['memoria']}/{r_nuevo['capacidad']}"):
                    creados_smartgsm.append(f"{r_nuevo['nombre']} {r_nuevo['memoria']}/{r_nuevo['capacidad']} ({r_nuevo['precio_actual']}€)")
                continue

            kv_base, match = base
            if kv_base in remotos_por_var or match["id"] in vistos_ids:
                # Ya hubo un anuncio explícito (con RAM/ROM) para este producto en el Excel.
                # Solo se sustituye si el anuncio sin RAM es más barato Y Smart-GSM confirma que la
                # variante mínima oficial coincide con la variante base publicada en la web.
                r_exp = remotos_por_var.get(kv_base)
                if not r_exp or ou.precio_num(r["precio_actual"]) >= ou.precio_num(r_exp["precio_actual"]) - 0.5:
                    continue
                sg_ram, sg_cap = smartgsm_variante_minima(r["nombre"])
                if not sg_ram or not sg_cap or (str(sg_ram), str(sg_cap)) != (kv_base[1], kv_base[2]):
                    continue

            vistos_ids.add(match["id"])
            por_org_prev = ou.leer_ofertas_por_origen(match)
            meta_m = {m.get("key"): str(m.get("value", "")) for m in (match.get("meta_data") or []) if isinstance(m, dict)}
            etq_var = f"{kv_base[1]}GB/{'1TB' if int(kv_base[2]) >= 1024 else kv_base[2] + 'GB'}"

            otros_precios = sorted(
                ou.precio_num(o.get("precio"))
                for org_k, lst_o in por_org_prev.items()
                if org_k != "aliexpress"
                for o in lst_o
                if ou.precio_num(o.get("precio")) < float("inf")
            )
            if otros_precios:
                _ref = otros_precios[len(otros_precios) // 2]
            else:
                _ref = ou.precio_num(meta_m.get("precio_actual") or match.get("sale_price") or match.get("price"))

            if _ref < float("inf") and (r["precio_actual"] > _ref * ali.RATIO_CARO or r["precio_actual"] < _ref * ali.RATIO_BARATO):
                print(f"   ⛔ NO SE FUSIONA ({r['nombre']} sin RAM -> base {etq_var}): precio {r['precio_actual']}€ muy distinto al de la web ({int(_ref)}€)", flush=True)
                precio_raro.append((f"{r['nombre']} (base {etq_var})", r["precio_actual"], int(_ref)))
                continue

            ali_prev = por_org_prev.get("aliexpress") or []
            url_afiliado = r["url_afiliado"]
            url_oferta = url_afiliado
            if ali_prev and str(ali_prev[0].get("url_venta_larga", "")).strip() == url_afiliado and str(ali_prev[0].get("url_oferta", "")).startswith("https://is.gd/"):
                url_oferta = ali_prev[0]["url_oferta"]
            elif MODO_PUBLICAR:
                url_oferta = ph.acortar_url(url_afiliado)

            oferta = {
                "tienda": FUENTE,
                "precio": r["precio_actual"],
                "precio_anterior": r["precio_original"],
                "cupon": "OFERTA PROMO",
                "url_oferta": url_oferta,
                "url_venta_larga": url_afiliado,
                "enlace_importado": r["url_imp"],
                "url_limpia": r["url_imp"],
                "enviado_desde": ENVIADO_DESDE,
                "version": r["version"],
            }

            extra_fields = {}
            extra_meta = []
            img_nueva = url_imagen_carpeta(r["nombre"]) or ""
            if img_nueva and (meta_m.get("imagen_producto", "") != img_nueva or not match.get("images")):
                extra_fields["images"] = [{"src": img_nueva}]
                extra_meta.append({"key": "imagen_producto", "value": img_nueva})

            estado, cambios = ou.fusionar_origen_en_producto(
                wcapi,
                match,
                "aliexpress",
                [oferta],
                origen_urls=origen_urls,
                extra_fields=extra_fields,
                extra_meta=extra_meta,
                dry_run=(not MODO_PUBLICAR),
            )
            if estado == "sin_cambios":
                ignorados.append(f"{r['nombre']} (base {etq_var})")
            elif estado == "actualizado":
                print(f"🔄 {'FUSIONADO' if MODO_PUBLICAR else 'FUSIONARÍA'} (variante base {etq_var}): {match.get('name', r['nombre'])} (ID {match['id']}) ({', '.join(cambios)})", flush=True)
                actualizados.append((f"{r['nombre']} (base {etq_var})", cambios))
                fusionados_base.append(f"{match.get('name', r['nombre'])} {etq_var} ({r['precio_actual']}€)")
            else:
                fallidos.append(r["nombre"])
        except Exception as e:
            fallidos.append(r.get("nombre", "?"))
            print(f"❌ ERROR en {r.get('nombre','?')} (variante base): {e}", flush=True)

    # --- obsoletos (retira solo el bloque 'aliexpress'; si quedan otros orígenes, no borra el producto) ---
    retirados = []
    obsoletos = [l for l in propios if l["id"] not in vistos_ids]
    if FUENTE_EXCEL:
        print("\n🧹 Con la fuente Excel no se retiran obsoletos (el Excel es una selección parcial).", flush=True)
        obsoletos = []
    elif obsoletos:
        if len(remotos_por_var) < 10 or len(remotos_por_var) < 0.4 * max(len(propios), 1):
            print(f"\n🧹 Obsoletos: la lectura de hoy parece incompleta ({len(remotos_por_var)} frente a {len(propios)}). No se retira nada.", flush=True)
            obsoletos = []
        else:
            for l in obsoletos:
                est_ret, camb_ret = ou.retirar_origen_de_producto(
                    wcapi, l, "aliexpress", origen_urls=origen_urls, dry_run=(not MODO_PUBLICAR)
                )
                if est_ret == "papelera":
                    retirados.append(l)
                    print(f"   🧹 {'RETIRADO' if MODO_PUBLICAR else 'RETIRARÍA'} (papelera): {l.get('name', '')} (ID {l['id']})", flush=True)
                elif est_ret == "reducido":
                    actualizados.append((l.get("name", ""), ["retirada oferta AliExpress"] + camb_ret))
                    print(f"   🔄 {'RETIRADA OFERTA ALIEXPRESS' if MODO_PUBLICAR else 'RETIRARÍA OFERTA ALIEXPRESS'} (siguen otras tiendas): {l.get('name', '')} (ID {l['id']})", flush=True)

    print("\n" + "=" * 60, flush=True)
    print(f"📋 RESUMEN ({'PUBLICAR' if MODO_PUBLICAR else 'ENSAYO'}) {datetime.now().strftime('%Y-%m-%d %H:%M')}", flush=True)
    print("=" * 60, flush=True)
    print(f"a) NUEVOS {'creados' if MODO_PUBLICAR else 'que se crearían'}: {len(creados)} (tope por ejecución: {MAX_CREAR})", flush=True)
    if creados_smartgsm:
        print(f"   · De ellos resueltos con RAM/ROM mínimo de Smart-GSM: {len(creados_smartgsm)}", flush=True)
    print(f"   Quedan para la siguiente ejecución por el tope: {len(saltados_tope)}", flush=True)
    print(f"b) ACTUALIZADOS: {len(actualizados)}", flush=True)
    if remotos_sin_ram:
        print(f"   · Fusionados en variante base existente (sin RAM en título): {len(fusionados_base)}", flush=True)
        print(f"   · Sin RAM descartados (sin ficha en Smart-GSM): {len(sin_ram_sin_ficha)}", flush=True)
    print(f"c) SIN CAMBIOS: {len(ignorados)}", flush=True)
    print(f"d) YA EXISTEN POR OTRO IMPORTADOR (no se tocan): {len(ya_existen)}", flush=True)
    for nombre, nombre_web, imp in ya_existen:
        print(f"   - {nombre}  ==  {nombre_web}  [{imp}]", flush=True)
    print(f"   Descartados por precio muy distinto al de la web: {len(precio_raro)}", flush=True)
    for nombre, pr, ref in precio_raro:
        print(f"   - {nombre}: {pr}€ vs {ref}€ en la web", flush=True)
    print(f"   Rechazados por la comprobación de la ficha: {len(rechazados_ficha)} (fichas abiertas: {fichas_abiertas[0]})", flush=True)
    for nombre, motivo in rechazados_ficha:
        print(f"   - {nombre}: {motivo}", flush=True)
    print(f"e) RETIRADOS: {len(retirados) if MODO_PUBLICAR else len(obsoletos)}", flush=True)
    print(f"f) FALLIDOS: {len(fallidos)}", flush=True)


if __name__ == "__main__":
    main()
