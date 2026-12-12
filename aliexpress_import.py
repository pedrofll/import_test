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

import aliexpress_api as ali
import aliexpress_ficha as ficha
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
    return {
        "nombre": v["nombre"],
        "memoria": f"{v['ram']}GB",
        "capacidad": f"{v['cap']}GB" if v["cap"] < 1024 else "1TB",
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
    if FUENTE_EXCEL:
        import aliexpress_excel
        vistos = aliexpress_excel.cargar_excel()
        buenos, descartes = ali.filtrar(vistos)
    else:
        buenos, descartes = ali.obtener_productos()
    remotos = [_a_registro(v) for v in buenos.values()]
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

    propios, ajenos = cargar_productos_web()
    print(f"📦 En la web con importado_de='{ID_IMPORTACION}': {len(propios)} | AliExpress de otros importadores: {len(ajenos)}", flush=True)

    por_item = {l["item"]: l for l in propios if l["item"]}
    creados, actualizados, ignorados, ya_existen, saltados_tope, fallidos, precio_raro = [], [], [], [], [], [], []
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

    for r in remotos:
        item = r["id_item"]
        try:
            if item in ajenos and item not in por_item:
                a = ajenos[item]
                ya_existen.append((r["nombre"], a["nombre"], a["importado_de"]))
                continue

            match = por_item.get(item)
            if match:
                vistos_ids.add(match["id"])
                try:
                    p_acf = int(float(match["meta"].get("precio_actual", 0) or 0))
                    p_orig = int(float(match["meta"].get("precio_original", 0) or 0))
                except Exception:
                    p_acf = p_orig = 0
                cambios = []
                if r["precio_actual"] != p_acf:
                    cambios.append(f'precio_actual: {p_acf}€ -> {r["precio_actual"]}€')
                if r["precio_original"] != p_orig:
                    cambios.append(f'precio_original: {p_orig}€ -> {r["precio_original"]}€')
                if match["nombre"] != r["nombre"] or match["meta"].get("memoria", "") != r["memoria"]:
                    cambios.append(f'nombre/memoria: {match["nombre"]} {match["meta"].get("memoria","")} -> {r["nombre"]} {r["memoria"]}')
                img_nueva = url_imagen_carpeta(r["nombre"]) or ""
                if img_nueva and (match["meta"].get("imagen_producto", "") != img_nueva or not match.get("tiene_foto")):
                    cambios.append("foto: se pone la de la carpeta imagenes/")
                if not cambios:
                    ignorados.append(r["nombre"])
                    continue
                print(f"🔄 {'ACTUALIZANDO' if MODO_PUBLICAR else 'ACTUALIZARÍA'}: {r['nombre']} ({', '.join(cambios)})", flush=True)
                if r["precio_actual"] != p_acf and not verificar(r):
                    print("   ⛔ NO SE ACTUALIZA: el precio no se pudo confirmar en la ficha", flush=True)
                    continue
                if MODO_PUBLICAR:
                    payload = {
                        "regular_price": str(r["precio_original"]),
                        "sale_price": str(r["precio_actual"]),
                        "name": r["nombre"],
                        "meta_data": [
                            {"key": "precio_actual", "value": str(r["precio_actual"])},
                            {"key": "precio_original", "value": str(r["precio_original"])},
                            {"key": "memoria", "value": r["memoria"]},
                            {"key": "capacidad", "value": r["capacidad"]},
                            {"key": "nombre_movil_final", "value": r["nombre"]},
                        ],
                    }
                    if img_nueva and (match["meta"].get("imagen_producto", "") != img_nueva or not match.get("tiene_foto")):
                        payload["images"] = [{"src": img_nueva}]
                        payload["meta_data"].append({"key": "imagen_producto", "value": img_nueva})
                    wcapi.put(f'products/{match["id"]}', payload)
                actualizados.append((r["nombre"], cambios))
                continue

            # --- producto nuevo ---
            if len(creados) >= MAX_CREAR:
                saltados_tope.append(r["nombre"])
                continue

            url_afiliado = r["url_afiliado"]
            if MODO_PUBLICAR:
                url_oferta = ph.acortar_url(url_afiliado)
            else:
                url_oferta = "(se acortaría con is.gd)"
            print("-" * 60, flush=True)
            print(f"🆕 {'CREANDO' if MODO_PUBLICAR else 'CREARÍA'}: {r['nombre']} | {r['memoria']}/{r['capacidad']} | "
                  f"{r['precio_actual']}€ (antes {r['precio_original']}€) | {r['version']} | ventas {r['ventas']} | {r['tienda']}", flush=True)
            print(f"   ficha:    {r['url_imp']}", flush=True)
            print(f"   afiliado: {url_afiliado}", flush=True)
            print(f"   oferta:   {url_oferta}", flush=True)
            print(f"   imagen:   {r['img']}", flush=True)
            _iguales = AJENOS_CLAVE.get((r["nombre"].strip().lower(), r["memoria"], r["capacidad"]))
            if _iguales:
                print(f"   ℹ️ Ya hay en la web el mismo móvil (nombre+memoria+capacidad) de: "
                      f"{', '.join(sorted(set(f'{f} {p}€' for f, p in _iguales)))}", flush=True)
                _precios = sorted(p for _, p in _iguales if p)
                if _precios:
                    _ref = _precios[len(_precios) // 2]
                    if r["precio_actual"] > _ref * ali.RATIO_CARO or r["precio_actual"] < _ref * ali.RATIO_BARATO:
                        print(f"   ⛔ NO SE CREA: precio {r['precio_actual']}€ muy distinto al de la web para el mismo móvil ({_ref}€)", flush=True)
                        precio_raro.append((r["nombre"], r["precio_actual"], _ref))
                        continue

            if not verificar(r):
                print("   ⛔ NO SE CREA: no supera la comprobación de la ficha", flush=True)
                continue

            if not MODO_PUBLICAR:
                creados.append(r["nombre"])
                continue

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
                    {"key": "codigo_de_descuento", "value": ""},
                    {"key": "enviado_desde", "value": ENVIADO_DESDE},
                    {"key": "enviado_desde_tg", "value": ENVIADO_DESDE_TG},
                    {"key": "enlace_de_compra_importado", "value": r["url_imp"]},
                    {"key": "url_importada_sin_afiliado", "value": r["url_imp"]},
                    {"key": "url_sin_acortar_con_mi_afiliado", "value": url_afiliado},
                    {"key": "url_oferta", "value": url_oferta},
                    {"key": "imagen_producto", "value": r.get("img", "")},
                    {"key": "version", "value": r["version"]},
                ],
            }
            ok = False
            for intento in range(1, 4):
                res = wcapi.post("products", data)
                if res.status_code in (200, 201):
                    prod = res.json()
                    ok = True
                    vistos_ids.add(prod.get("id"))
                    creados.append(r["nombre"])
                    print(f"✅ CREADO -> ID: {prod.get('id')}", flush=True)
                    try:
                        corta = ph.acortar_url(prod.get("permalink", ""))
                        if corta:
                            wcapi.put(f"products/{prod.get('id')}", {"meta_data": [{"key": "url_post_acortada", "value": corta}]})
                    except Exception:
                        pass
                    break
                print(f"⚠️ Woo error {res.status_code}: {(res.text or '')[:200]}", flush=True)
                time.sleep(10)
            if not ok:
                fallidos.append(r["nombre"])
        except Exception as e:
            fallidos.append(r["nombre"])
            print(f"❌ ERROR en {r.get('nombre','?')}: {e}", flush=True)

    # --- obsoletos (solo propios) ---
    retirados = []
    obsoletos = [l for l in propios if l["id"] not in vistos_ids]
    if FUENTE_EXCEL:
        print("\n🧹 Con la fuente Excel no se retiran obsoletos (el Excel es una selección parcial).", flush=True)
        obsoletos = []
    elif MODO_PUBLICAR:
        retirados = ph.retirar_obsoletos(propios, vistos_ids, len(remotos), lista_completa=True, minimo=10, ratio=0.4)
    elif obsoletos:
        print(f"\n🧹 Retiraría {len(obsoletos)} productos propios que ya no aparecen:", flush=True)
        for l in obsoletos:
            print(f"   - {l['nombre']} (ID {l['id']})", flush=True)

    print("\n" + "=" * 60, flush=True)
    print(f"📋 RESUMEN ({'PUBLICAR' if MODO_PUBLICAR else 'ENSAYO'}) {datetime.now().strftime('%Y-%m-%d %H:%M')}", flush=True)
    print("=" * 60, flush=True)
    print(f"a) NUEVOS {'creados' if MODO_PUBLICAR else 'que se crearían'}: {len(creados)} (tope por ejecución: {MAX_CREAR})", flush=True)
    print(f"   Quedan para la siguiente ejecución por el tope: {len(saltados_tope)}", flush=True)
    print(f"b) ACTUALIZADOS: {len(actualizados)}", flush=True)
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
