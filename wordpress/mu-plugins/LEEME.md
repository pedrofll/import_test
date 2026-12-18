# mu-plugins de ofertasdemoviles.com

Copia de los mu-plugins que viven en `wp-content/mu-plugins/` del hosting (no se despliegan solos desde aquí).

- `origen-importacion.php`: columnas de la tabla de productos (Origen, Tienda, Vista del producto, Enlace importado, Enlace de venta, Precio oferta, Precio original) y filtros por origen y tienda (incluyendo tiendas dentro del campo JSON `ofertas_tiendas`).
- `ficha-caracteristicas.php`: bloque "Características" en la ficha de producto, a partir de la descripción de su subcategoría (la rellena `smartgsm_specs.py`).
- `ofertas-tiendas.php`: muestra "Desde X €" y el número de tiendas en las tarjetas `.omv-card` de productos con múltiples ofertas, y una tabla de ofertas ordenadas por precio con botones "Comprar en…" dentro de la ficha `[omv_single]`.
