# Diagnóstico temporal: estructura y volumen de las páginas /marcas/<marca>
import os, re, sys, time, urllib.parse
import requests
from bs4 import BeautifulSoup

base = os.environ.get("SOURCE_URL_COMPRAS", "").strip().rstrip("/").split("/ofertas")[0].rstrip("/")
H = {"User-Agent": "Mozilla/5.0", "Accept-Language": "es-ES,es;q=0.9"}
print("dominio configurado:", "sí" if base else "NO")

def get(url):
    r = requests.get(url, headers=H, timeout=40)
    return r.status_code, r.url.split("/marcas")[0].replace(base, "<BASE>"), r.text

# 1) estructura de la primera página de Xiaomi
st, fin, html = get(f"{base}/marcas/xiaomi")
print("xiaomi p1:", st, "dest:", fin, "bytes:", len(html))
print("contiene 'Cargando...':", "Cargando" in html, "| href=/telefonos/:", html.count('href="/telefonos/'), "| animate-pulse:", "animate-pulse" in html)
soup = BeautifulSoup(html, "lxml")
lis = soup.select("ul.grid li")
print("ul.grid li:", len(lis))
for li in lis[:3]:
    print("---- LI ----")
    print(str(li)[:1400])
pags = sorted({a["href"] for a in soup.select("a[href]") if "/page/" in a["href"]})
print("enlaces de paginación:", [p.replace(base, "<BASE>") for p in pags][:12])
print("__NEXT_DATA__:", "__NEXT_DATA__" in html)

# 2) volumen por marca (solo móviles: enlaces /telefonos/)
def modelos(html):
    s = BeautifulSoup(html, "lxml")
    out = {}
    for a in s.select("a[href^='/telefonos/']"):
        p = a.select_one("p.font-bold") or a.select_one("p")
        nombre = (p.get_text(strip=True) if p else a.get_text(" ", strip=True))[:80]
        txt = a.get_text(" ", strip=True)
        out[a["href"]] = (nombre, txt)
    return out

total_modelos = 0
for marca in ("xiaomi", "apple", "vivo", "samsung", "realme", "poco", "oppo", "redmi"):
    todos = {}
    pagina = 1
    while pagina <= 60:
        url = f"{base}/marcas/{marca}" + (f"/page/{pagina}" if pagina > 1 else "")
        try:
            st, _, h = get(url)
        except Exception as e:
            print(marca, "p", pagina, "error", e); break
        if st != 200:
            print(marca, "p", pagina, "status", st); break
        m = modelos(h)
        nuevos = {k: v for k, v in m.items() if k not in todos}
        if not nuevos:
            break
        todos.update(nuevos)
        pagina += 1
        time.sleep(0.3)
    con_precio = [k for k, (n, t) in todos.items() if "Precio no disponible" not in t]
    tablets = [k for k, (n, t) in todos.items() if re.search(r"tab|pad", n, re.I)]
    print(f"MARCA {marca}: páginas={pagina-1} móviles(/telefonos)={len(todos)} con_precio={len(con_precio)} con_Pad/Tab={len(tablets)}")
    for k in list(todos)[:3]:
        print("   ej:", todos[k])
    if tablets:
        print("   Pad/Tab ej:", [todos[k][0] for k in tablets[:6]])
    total_modelos += len(con_precio)
print("TOTAL modelos con precio:", total_modelos)
