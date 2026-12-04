# Diagnóstico temporal 2: HTML real de una tarjeta de marca, de su imagen y de la ficha
import os, re, time
import requests
from bs4 import BeautifulSoup

base = os.environ.get("SOURCE_URL_COMPRAS", "").strip().rstrip("/").split("/ofertas")[0].rstrip("/")
H = {"User-Agent": "Mozilla/5.0", "Accept-Language": "es-ES,es;q=0.9"}
def mask(t): return t.replace(base, "<BASE>")

def get(url):
    r = requests.get(url, headers=H, timeout=40)
    return r.status_code, r.text

st, html = get(f"{base}/marcas/xiaomi")
soup = BeautifulSoup(html, "lxml")
anchors = soup.select("a[href^='/telefonos/']")
print("anchors /telefonos/:", len(anchors))
for a in anchors[:3] + anchors[-2:]:
    print("---- A ----")
    print(mask(str(a))[:1500])
    par = a.find_parent("li")
    print("   parent li:", par is not None, "| img dentro del a:", a.select_one("img") is not None, "| img en li:", (par.select_one("img") is not None) if par else None)
    if par is not None and a.select_one("img") is None:
        print("   LI:", mask(str(par))[:1200])
print("tablets/otros enlaces en la página:", sorted({re.sub(r'/[^/]+$', '/', a['href']) for a in soup.select('ul.grid a[href]')})[:15])

# ficha de un modelo: imagen og:image y estructura de la imagen principal
st2, h2 = get(f"{base}/telefonos/xiaomi-18-pro")
print("ficha:", st2, len(h2))
m = re.search(r'<meta[^>]+property="og:image"[^>]*>', h2, re.I)
print("og:image tag:", mask(m.group(0))[:400] if m else None)
s2 = BeautifulSoup(h2, "lxml")
imgs = [mask(str(i))[:300] for i in s2.select("img")[:4]]
print("primeras img de la ficha:", imgs)

# páginas de marca vacías / altas
for u in (f"{base}/marcas/redmi", f"{base}/marcas/xiaomi/page/12", f"{base}/marcas/xiaomi/page/19"):
    try:
        s, h = get(u)
        ss = BeautifulSoup(h, "lxml")
        print(mask(u), s, len(h), "telefonos:", len(ss.select("a[href^='/telefonos/']")), "h1:", (ss.h1.get_text(strip=True) if ss.h1 else None))
        otros = sorted({a['href'].split('/')[1] for a in ss.select('ul.grid a[href]') if a['href'].startswith('/')})
        print("   categorías en el listado:", otros[:10])
    except Exception as e:
        print(mask(u), "error", e)
