"""Comprueba que las claves de WooCommerce funcionan antes de lanzar un importador."""
import os
import sys
import time

import requests

url = (os.environ.get("WP_URL") or "").strip().rstrip("/")
key = (os.environ.get("WP_KEY") or "").strip()
secret = (os.environ.get("WP_SECRET") or "").strip()

faltan = [n for n, v in (("WP_URL", url), ("WP_KEY", key), ("WP_SECRET", secret)) if not v]
if faltan:
    sys.exit("ERROR: faltan estos secretos de GitHub: " + ", ".join(faltan))

# La web a veces tarda en responder (hosting compartido): se reintenta antes de dar la ejecución por fallida.
r = None
ultimo = ""
for intento in range(1, 5):
    try:
        r = requests.get(url + "/wp-json/wc/v3/products", params={"per_page": 1}, auth=(key, secret), timeout=60)
        if r.status_code < 500 and r.status_code != 429:
            break
        ultimo = f"codigo {r.status_code}"
    except requests.RequestException as e:
        r = None
        ultimo = e.__class__.__name__
    print(f"Intento {intento}/4 sin respuesta valida ({ultimo}).", flush=True)
    if intento < 4:
        time.sleep(30 * intento)
if r is None:
    sys.exit(f"ERROR: no se pudo conectar con {url} tras 4 intentos: {ultimo}")

if r.status_code == 200:
    print("OK: WooCommerce responde y las claves son validas.")
elif r.status_code in (401, 403):
    sys.exit("ERROR: WooCommerce rechaza las claves (WP_KEY o WP_SECRET incorrectas o sin permisos).")
elif r.status_code == 404:
    sys.exit("ERROR: no existe la API de WooCommerce en WP_URL. Revisa la direccion y que WooCommerce este activo.")
else:
    sys.exit(f"ERROR: WooCommerce respondio con el codigo {r.status_code}.")
