"""Elimina de la web todos los productos importados de un origen (campo importado_de).

Variables de entorno:
  WP_URL, WP_KEY, WP_SECRET   claves de WooCommerce
  LIM_ORIGEN       texto que debe contener importado_de (p. ej. "comprasmartphone", "Telegram_Chinabay", "AliExpress API").
                   Vacío = solo lista los orígenes que hay y no borra nada.
  LIM_MODO         "papelera" (por defecto, se puede restaurar) o "definitivo" (no se puede deshacer)
  LIM_CONFIRMAR    debe ser exactamente BORRAR; si no, solo se muestra lo que se borraría
"""
import os
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from woocommerce import API

ORIGEN = os.environ.get("LIM_ORIGEN", "").strip()
MODO = os.environ.get("LIM_MODO", "papelera").strip().lower()
CONFIRMAR = os.environ.get("LIM_CONFIRMAR", "").strip()

wcapi = API(url=os.environ.get("WP_URL", ""), consumer_key=os.environ.get("WP_KEY", ""),
            consumer_secret=os.environ.get("WP_SECRET", ""), version="wc/v3", timeout=60)


def cargar():
    """Todos los productos (incluidos borradores y, en modo definitivo, los de la papelera)."""
    estados = ["publish", "draft", "pending", "private"] + (["trash"] if MODO == "definitivo" else [])
    productos = []
    for estado in estados:
        pagina = 1
        while True:
            for intento in range(3):
                try:
                    r = wcapi.get("products", params={"per_page": 100, "page": pagina, "status": estado})
                    res = r.json()
                    break
                except Exception:
                    time.sleep(3)
                    res = None
            if not res or isinstance(res, dict):
                break
            for p in res:
                meta = {m["key"]: str(m.get("value", "")) for m in p.get("meta_data", [])}
                productos.append({"id": p["id"], "nombre": p.get("name", ""), "estado": p.get("status", estado),
                                  "importado_de": meta.get("importado_de", ""), "fuente": meta.get("fuente", "")})
            if len(res) < 100:
                break
            pagina += 1
    return productos


def borrar(p):
    for intento in range(3):
        try:
            r = wcapi.delete(f"products/{p['id']}", params={"force": MODO == "definitivo"})
            if r.status_code in (200, 201):
                return True
        except Exception:
            pass
        time.sleep(2)
    return False


def main():
    print(f"=== LIMPIAR ORIGEN | origen='{ORIGEN}' | modo={MODO} ===", flush=True)
    if MODO not in ("papelera", "definitivo"):
        sys.exit("ERROR: LIM_MODO debe ser 'papelera' o 'definitivo'.")
    productos = cargar()
    print(f"Productos leídos: {len(productos)}", flush=True)
    cuenta = Counter(p["importado_de"] or "(sin origen)" for p in productos)
    print("\nOrígenes en la web (importado_de):", flush=True)
    for o, n in cuenta.most_common():
        print(f"   {n:>5}  {o}", flush=True)
    if not ORIGEN:
        print("\nNo se ha indicado origen: no se borra nada.", flush=True)
        return
    objetivo = [p for p in productos if ORIGEN.lower() in p["importado_de"].lower()]
    print(f"\nProductos que coinciden con '{ORIGEN}': {len(objetivo)}", flush=True)
    por_estado = Counter(p["estado"] for p in objetivo)
    print("   " + ", ".join(f"{e}: {n}" for e, n in por_estado.items()), flush=True)
    if not objetivo:
        return
    if CONFIRMAR != "BORRAR":
        print("\n⚠️ No se ha escrito BORRAR en 'confirmar': no se borra nada.", flush=True)
        for p in objetivo[:15]:
            print(f"   ID {p['id']} | {p['fuente']} | {p['nombre']}", flush=True)
        return
    print(f"\n🗑️ Borrando {len(objetivo)} productos ({'DEFINITIVO' if MODO == 'definitivo' else 'a la papelera'})...", flush=True)
    ok = 0
    with ThreadPoolExecutor(max_workers=4) as ex:
        for i, hecho in enumerate(ex.map(borrar, objetivo), 1):
            ok += 1 if hecho else 0
            if i % 50 == 0:
                print(f"   {i}/{len(objetivo)}", flush=True)
    print(f"\n✅ Hechos: {ok} | Fallidos: {len(objetivo) - ok}", flush=True)


if __name__ == "__main__":
    main()
