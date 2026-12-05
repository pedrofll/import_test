"""Sonda de precios (solo diagnóstico): para varios artículos muestra TODOS los campos de precio que devuelve la API,
para compararlos con el precio que se ve en la ficha de AliExpress (España, EUR)."""
import json
import time

import aliexpress_api as ali

# id -> precio visto en la ficha (con IVA, sin cupón de 5€) el 05/12/2026
FICHA = {
    "1005012930574774": ("Poco X8 Pro 8/256", 469.75),
    "1005013182762990": ("Redmi Note 14 Pro+ 8/256", 298.33),
    "1005012153657373": ("Honor 600 Pro 12/512", 714.58),
    "1005013577134478": ("Galaxy S25 Ultra 12/512", 1135.87),
    "1005012101289367": ("Honor 600 Lite 8/256", 462.35),
}

for pid, (nombre, real) in FICHA.items():
    for pais in ("ES", ""):
        extra = {"product_ids": pid, "tracking_id": ali.TRACKING_ID, "target_currency": "EUR", "target_language": "ES"}
        if pais:
            extra["country"] = pais
        st, js = ali.llamar("aliexpress.affiliate.productdetail.get", extra)
        print(f"\n▶ {nombre} (id {pid}) | ficha real {real}€ | country={pais or '(sin)'} | HTTP {st}", flush=True)
        try:
            p = js["aliexpress_affiliate_productdetail_get_response"]["resp_result"]["result"]["products"]["product"][0]
            for k in sorted(p):
                if any(s in k.lower() for s in ("price", "discount", "volume", "currency", "commission", "ship", "coupon", "promo")) and "link" not in k.lower() and "url" not in k.lower():
                    print(f"   {k} = {p[k]}")
        except Exception:
            print("   ", json.dumps(js, ensure_ascii=False)[:400])
        time.sleep(1.2)
