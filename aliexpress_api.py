"""AliExpress Afiliados (API oficial): búsqueda de móviles y enlace de afiliado propio.

FASE 1 (este fichero): solo CONSULTA y muestra lo que encontraría. No toca la web ni los canales.
Variables de entorno: ALI_APP_KEY, ALI_APP_SECRET, ALI_TRACKING_ID (por defecto 'marpe').
"""
import hashlib
import hmac
import json
import os
import re
import sys
import time

import requests

ENDPOINT = "https://api-sg.aliexpress.com/sync"
APP_KEY = os.environ.get("ALI_APP_KEY", "").strip()
APP_SECRET = os.environ.get("ALI_APP_SECRET", "").strip()
TRACKING_ID = os.environ.get("ALI_TRACKING_ID", "").strip() or "marpe"

# Búsquedas (palabras clave). Categoría 509 = Teléfonos y telecomunicaciones.
BUSQUEDAS = [
    "smartphone global version 5G",
    "xiaomi redmi note",
    "poco x",
    "realme",
    "samsung galaxy",
    "honor",
    "oppo",
    "motorola",
]
POR_PAGINA = 20
PRECIO_MIN = 80.0       # mismo suelo que compras.py para móviles
PRECIO_MAX = 2500.0
CAMPOS = ("product_id,product_title,product_main_image_url,target_sale_price,target_original_price,"
          "promotion_link,product_detail_url,discount,first_level_category_name,second_level_category_name,"
          "lastest_volume,evaluate_rate,shop_name,commission_rate,target_sale_price_currency")


def firmar(params: dict) -> str:
    base = "".join(f"{k}{params[k]}" for k in sorted(params))
    return hmac.new(APP_SECRET.encode(), base.encode(), hashlib.sha256).hexdigest().upper()


def llamar(metodo: str, extra: dict):
    params = {
        "app_key": APP_KEY,
        "timestamp": str(int(time.time() * 1000)),
        "sign_method": "sha256",
        "method": metodo,
        **{k: str(v) for k, v in extra.items()},
    }
    params["sign"] = firmar(params)
    r = requests.post(ENDPOINT, data=params, timeout=40)
    try:
        return r.status_code, r.json()
    except Exception:
        return r.status_code, {"raw": r.text[:300]}


def buscar(palabra: str, pagina: int = 1):
    st, js = llamar("aliexpress.affiliate.product.query", {
        "keywords": palabra,
        "category_ids": "509",
        "page_no": pagina,
        "page_size": POR_PAGINA,
        "sort": "LAST_VOLUME_DESC",
        "target_currency": "EUR",
        "target_language": "ES",
        "ship_to_country": "ES",
        "tracking_id": TRACKING_ID,
        "platform_product_type": "ALL",
        "fields": CAMPOS,
    })
    resp = js.get("aliexpress_affiliate_product_query_response")
    if not resp:
        print(f"⚠️ '{palabra}': HTTP {st}, respuesta inesperada: {json.dumps(js, ensure_ascii=False)[:400]}")
        return []
    res = resp.get("resp_result") or {}
    if str(res.get("resp_code")) != "200":
        print(f"⚠️ '{palabra}': resp_code={res.get('resp_code')} msg={res.get('resp_msg')}")
        return []
    prods = ((res.get("result") or {}).get("products") or {}).get("product") or []
    return prods


_RE_MEM_CAP = re.compile(r"(\d{1,2})\s*GB\s*(?:\+|/|,|\s)\s*(\d{2,4})\s*GB|(\d{1,2})\s*GB\s*RAM.*?(\d{2,4})\s*GB", re.I)
_RUIDO = re.compile(r"\b(global version|versi[oó]n global|original|nuevo|new|smartphone|m[oó]vil|tel[eé]fono|celular|cellphone|"
                    r"mobile phone|5g|4g|nfc|dual sim|android|official|oficial|free shipping|env[ií]o gratis)\b", re.I)


def limpiar_titulo(t: str):
    """Devuelve (nombre, ram, capacidad) o (nombre, '', '') si no se pueden sacar."""
    t = re.sub(r"\s+", " ", t or "").strip()
    ram = cap = ""
    m = _RE_MEM_CAP.search(t)
    if m:
        ram = m.group(1) or m.group(3)
        cap = m.group(2) or m.group(4)
    nombre = t
    nombre = re.sub(r"\d{1,2}\s*GB\s*(?:RAM)?\s*[+/,]?\s*\d{2,4}\s*(?:GB|TB)?", " ", nombre, flags=re.I)
    nombre = re.sub(r"\b\d{2,4}\s*GB\b", " ", nombre, flags=re.I)
    nombre = _RUIDO.sub(" ", nombre)
    nombre = re.sub(r"[|,;()\[\]{}\-–—+/]+", " ", nombre)
    nombre = re.sub(r"\s+", " ", nombre).strip()
    nombre = " ".join(nombre.split()[:5])
    return nombre, ram, cap


def main():
    if not APP_KEY or not APP_SECRET:
        print("❌ Faltan ALI_APP_KEY / ALI_APP_SECRET")
        sys.exit(1)
    vistos = {}
    for palabra in BUSQUEDAS:
        prods = buscar(palabra)
        print(f"🔎 '{palabra}': {len(prods)} resultados", flush=True)
        for p in prods:
            vistos.setdefault(str(p.get("product_id")), p)
        time.sleep(0.4)

    print(f"\n📦 Productos distintos: {len(vistos)}\n")
    validos = 0
    for pid, p in vistos.items():
        try:
            precio = float(p.get("target_sale_price") or 0)
            orig = float(p.get("target_original_price") or 0)
        except ValueError:
            continue
        nombre, ram, cap = limpiar_titulo(p.get("product_title", ""))
        motivos = []
        if not (PRECIO_MIN <= precio <= PRECIO_MAX):
            motivos.append(f"precio {precio}")
        if not ram or not cap:
            motivos.append("sin RAM/capacidad")
        estado = "✅" if not motivos else "❌ " + ", ".join(motivos)
        if not motivos:
            validos += 1
        print("-" * 70)
        print(f"{estado}  {p.get('product_title','')[:110]}")
        print(f"   nombre: {nombre} | RAM {ram or '?'} | ROM {cap or '?'}")
        print(f"   precio: {precio} € (antes {orig} €) | ventas: {p.get('lastest_volume')} | valoración: {p.get('evaluate_rate')}")
        print(f"   categoría: {p.get('first_level_category_name')} / {p.get('second_level_category_name')} | tienda: {p.get('shop_name')}")
        print(f"   enlace afiliado: {p.get('promotion_link')}")
        print(f"   imagen: {p.get('product_main_image_url')}")
    print(f"\n✅ Válidos tras filtros: {validos} de {len(vistos)}")


if __name__ == "__main__":
    main()
