"""Comprueba que las claves de WooCommerce funcionan antes de lanzar un importador."""
import os
import sys

import requests

url = (os.environ.get("WP_URL") or "").strip().rstrip("/")
key = (os.environ.get("WP_KEY") or "").strip()
secret = (os.environ.get("WP_SECRET") or "").strip()

faltan = [n for n, v in (("WP_URL", url), ("WP_KEY", key), ("WP_SECRET", secret)) if not v]
if faltan:
    sys.exit("ERROR: faltan estos secretos de GitHub: " + ", ".join(faltan))

try:
    r = requests.get(url + "/wp-json/wc/v3/products", params={"per_page": 1}, auth=(key, secret), timeout=30)
except requests.RequestException as e:
    sys.exit(f"ERROR: no se pudo conectar con {url}: {e.__class__.__name__}")

if r.status_code == 200:
    print("OK: WooCommerce responde y las claves son validas.")
elif r.status_code in (401, 403):
    sys.exit("ERROR: WooCommerce rechaza las claves (WP_KEY o WP_SECRET incorrectas o sin permisos).")
elif r.status_code == 404:
    sys.exit("ERROR: no existe la API de WooCommerce en WP_URL. Revisa la direccion y que WooCommerce este activo.")
else:
    sys.exit(f"ERROR: WooCommerce respondio con el codigo {r.status_code}.")
