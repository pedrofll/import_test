"""Lee los Excel exportados del Centro de anuncios del portal de afiliados de AliExpress (portals.aliexpress.com).

Esos archivos traen el precio real de la ficha (España/EUR), el enlace de afiliado corto, las ventas y el título,
así que no hace falta la API de búsqueda ni abrir fichas (que dan captcha desde GitHub).

Se leen todos los .xls/.xlsx de la carpeta aliexpress_excel/ del repositorio (o ALI_EXCEL_DIR).
Devuelve un diccionario {id: producto} con los mismos campos que usa aliexpress_api.filtrar().
"""
import glob
import os
import re

CARPETA = os.environ.get("ALI_EXCEL_DIR", "aliexpress_excel")


def _num(v):
    t = re.sub(r"[^\d.,]", "", str(v))
    if "," in t and t.rfind(",") > t.rfind("."):
        t = t.replace(".", "").replace(",", ".")
    else:
        t = t.replace(",", "")
    try:
        return float(t)
    except ValueError:
        return 0.0


def cargar_excel(carpeta=None):
    import pandas as pd
    carpeta = carpeta or CARPETA
    archivos = sorted(glob.glob(os.path.join(carpeta, "*.xls")) + glob.glob(os.path.join(carpeta, "*.xlsx")))
    print(f"📄 Excel del portal en '{carpeta}': {len(archivos)} archivo(s)", flush=True)
    vistos = {}
    for f in archivos:
        df = pd.read_excel(f)
        n = 0
        for _, r in df.iterrows():
            pid = str(r.get("ProductId", "")).split(".")[0].strip()
            if not pid.isdigit():
                continue
            vistos[pid] = {
                "product_id": pid,
                "product_title": str(r.get("Product Desc") or ""),
                "product_main_image_url": str(r.get("Image Url") or ""),
                "target_sale_price": _num(r.get("Discount Price")),
                "target_original_price": _num(r.get("Origin Price")),
                "promotion_link": str(r.get("Promotion Url") or ""),
                "lastest_volume": int(_num(r.get("Sales180Day"))),
                "evaluate_rate": str(r.get("Positive Feedback") or ""),
                "shop_name": "AliExpress",
                "second_level_category_name": "Teléfonos móviles",   # el filtro del portal ya es de móviles
            }
            n += 1
        print(f"   {os.path.basename(f)}: {n} productos", flush=True)
    return vistos
