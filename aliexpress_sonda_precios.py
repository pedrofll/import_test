"""Sonda 2 (diagnóstico): ¿algún método/parámetro de la API devuelve los mismos precios que el Excel del portal?
Compara con los 56 productos del Excel exportado el 05/12/2026 (España/EUR)."""
import json
import time

import aliexpress_api as ali

EXCEL = {"1005013125180536": 337.46, "1005012156811411": 376.29, "1005011977626866": 581.31, "1005013028243037": 245.77, "1005013235394356": 375.0, "1005013141528622": 299.0, "1005012930574774": 469.75, "1005012021555596": 980.38, "1005011997801115": 738.82, "1005013214238498": 312.99, "1005012142292031": 262.48, "1005011898318386": 352.84, "1005013142320073": 279.0, "1005012734933402": 531.99, "1005013080153648": 363.74, "1005013057102162": 274.89, "1005013182762990": 298.33, "1005012931536748": 580.7, "1005012930681758": 505.91, "1005013100133233": 458.01, "1005013275482340": 377.54, "1005013091810807": 458.01, "1005012572784731": 391.83, "1005011734407506": 808.85, "1005011773124359": 373.87, "1005013153998259": 345.18, "1005012532632119": 728.02, "1005013099619579": 369.25, "1005013036945467": 228.51, "1005013005788421": 729.99, "1005012171092157": 249.99, "1005013070326336": 321.08, "1005012130919755": 277.92, "1005012158900473": 710.69, "1005012271042998": 427.99, "1005012328821895": 332.08, "1005013264603637": 409.91, "1005012470269594": 539.0, "1005012950169523": 519.0, "1005012498201885": 538.18, "1005009030888487": 473.55, "1005011645693897": 493.95, "1005010595521379": 844.21, "1005013113844428": 689.0, "1005012854996304": 208.03, "1005013212536931": 189.99, "1005010449841086": 528.4, "1005012899013172": 558.3, "1005012683475843": 364.02, "1005012527639113": 571.71, "1005012047684449": 362.44, "1005012043597996": 501.43, "1005011654013141": 258.89, "1005013029033443": 322.36, "1005013215439686": 399.99, "1005013118784000": 629.0}


def sale(p):
    try:
        return float(p.get("target_sale_price") or p.get("sale_price") or 0)
    except ValueError:
        return 0.0


def informe(nombre, encontrados):
    ok = sum(1 for pid, pr in encontrados.items() if abs(pr - EXCEL[pid]) <= 0.02 * EXCEL[pid])
    print(f"\n=== {nombre}: {len(encontrados)} de {len(EXCEL)} devueltos, {ok} coinciden con el Excel (±2%) ===", flush=True)
    for pid, pr in list(encontrados.items())[:12]:
        print(f"   {pid}: API {pr:.2f} | Excel {EXCEL[pid]:.2f} {'OK' if abs(pr-EXCEL[pid])<=0.02*EXCEL[pid] else 'DIFERENTE'}", flush=True)


def productos(js, clave):
    try:
        return js[clave]["resp_result"]["result"]["products"]["product"]
    except Exception:
        return []


ids = list(EXCEL)
# A) detalle por lotes de 20 ids, con distintas combinaciones de parámetros
for etiqueta, extra in (
    ("productdetail country=ES", {"country": "ES"}),
    ("productdetail country=ES + ship_to_country=ES", {"country": "ES", "ship_to_country": "ES"}),
    ("productdetail country=ES + tax_rate=0.21", {"country": "ES", "tax_rate": "0.21"}),
):
    enc = {}
    for i in range(0, len(ids), 20):
        base = {"product_ids": ",".join(ids[i:i + 20]), "tracking_id": ali.TRACKING_ID, "target_currency": "EUR", "target_language": "ES"}
        base.update(extra)
        st, js = ali.llamar("aliexpress.affiliate.productdetail.get", base)
        for p in productos(js, "aliexpress_affiliate_productdetail_get_response"):
            enc[str(p.get("product_id"))] = sale(p)
        time.sleep(1)
    informe(etiqueta, enc)

# B) listados que usa el portal (Tendencias / Productos destacados / Comisión más alta)
for metodo, clave, extra in (
    ("aliexpress.affiliate.hotproduct.query", "aliexpress_affiliate_hotproduct_query_response", {"category_ids": "509"}),
    ("aliexpress.affiliate.hotproduct.query", "aliexpress_affiliate_hotproduct_query_response", {"keywords": "POCO X8 Pro"}),
    ("aliexpress.affiliate.product.query", "aliexpress_affiliate_product_query_response", {"keywords": "POCO X8 Pro", "sort": "LAST_VOLUME_DESC"}),
):
    enc = {}
    for pag in (1, 2, 3):
        base = {"tracking_id": ali.TRACKING_ID, "target_currency": "EUR", "target_language": "ES", "ship_to_country": "ES",
                "page_no": str(pag), "page_size": "50"}
        base.update(extra)
        st, js = ali.llamar(metodo, base)
        lst = productos(js, clave)
        if not lst:
            print("   sin resultados:", json.dumps(js, ensure_ascii=False)[:300], flush=True)
            break
        for p in lst:
            if str(p.get("product_id")) in EXCEL:
                enc[str(p.get("product_id"))] = sale(p)
        time.sleep(1)
    informe(f"{metodo} {extra}", enc)
