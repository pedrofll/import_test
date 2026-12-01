# Fotos propias de los móviles

Los scripts (Tel_china.py y china.py) miran primero esta carpeta. Si encuentran la foto del modelo,
la usan en lugar de cualquier otra fuente (origen `carpeta`).

## Nombre
El del modelo, en minúsculas y con guiones, sin "5G" / "4G" al final:

| Modelo | Archivo |
|---|---|
| Poco X8S | `poco-x8s.png` |
| Realme P4 Lite | `realme-p4-lite.png` |
| Redmi Note 17 Pro 5G | `redmi-note-17-pro.png` |

Extensiones admitidas: png, webp, jpg, jpeg. Las mayúsculas no importan y el símbolo `+` se lee como "plus" (`samsung-galaxy-s26-plus.png`, aunque `samsung-galaxy-s26+.png` también vale).

## Formato
- Cuadrada, **1024 x 1024 px**.
- PNG con fondo transparente.
- Móvil centrado, con un margen del 8-10 %, y el mismo tipo de vista en todas.
- Menos de unos 300 KB.

Si un PNG no es cuadrado o mide menos de 800 px, el log de la ejecución avisa.
