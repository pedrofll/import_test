<?php
/**
 * Plugin Name: Ofertas por tienda (tarjetas "Desde..." y comparador en ficha)
 * Description: Muestra "Desde X €" y el número de tiendas en las tarjetas de productos agrupados, y una tabla de ofertas ordenadas por precio con botón "Comprar en..." dentro de la ficha [omv_single].
 */
if (!defined('ABSPATH')) { exit; }

/**
 * Devuelve las ofertas guardadas en el meta JSON 'ofertas_tiendas',
 * filtradas y ordenadas de menor a mayor precio.
 */
function odm_obtener_ofertas_ordenadas($product_id) {
    $raw = get_post_meta($product_id, 'ofertas_tiendas', true);
    if (!is_string($raw) || $raw === '') { return array(); }
    $data = json_decode($raw, true);
    if (!is_array($data)) { return array(); }

    $ofertas = array();
    foreach ($data as $item) {
        if (!is_array($item)) { continue; }
        $tienda = trim((string) ($item['tienda'] ?? ''));
        $precio_raw = str_replace(',', '.', trim((string) ($item['precio'] ?? '')));
        $precio = is_numeric($precio_raw) ? (float) $precio_raw : 0.0;
        $url = trim((string) ($item['url_venta'] ?? ''));
        if ($url === '') { $url = trim((string) ($item['url_venta_larga'] ?? '')); }
        if ($tienda === '' || $precio <= 0 || $url === '') { continue; }

        $prev_raw = str_replace(',', '.', trim((string) ($item['precio_anterior'] ?? '')));
        $prev = is_numeric($prev_raw) ? (float) $prev_raw : $precio;
        if ($prev < $precio) { $prev = $precio; }

        $ofertas[] = array(
            'tienda'          => $tienda,
            'precio'          => $precio,
            'precio_anterior' => $prev,
            'cupon'           => trim((string) ($item['cupon'] ?? '')),
            'url_venta'       => $url,
            'enviado_desde'   => trim((string) ($item['enviado_desde'] ?? '')),
            'version'         => trim((string) ($item['version'] ?? '')),
        );
    }

    usort($ofertas, function ($a, $b) {
        if ($a['precio'] === $b['precio']) {
            return strcasecmp($a['tienda'], $b['tienda']);
        }
        return ($a['precio'] < $b['precio']) ? -1 : 1;
    });

    return $ofertas;
}

/** Formatea un número en euros al estilo español (p. ej. 279 € o 279,50 €). */
function odm_formatear_eur($valor) {
    $v = (float) $valor;
    $dec = (abs($v - round($v)) < 0.005) ? 0 : 2;
    return number_format($v, $dec, ',', '.') . ' €';
}

/** Resuelve el ID de producto a partir de su URL (con caché por petición). */
function odm_resolver_product_id_por_url($url) {
    static $cache = array();
    $url = html_entity_decode((string) $url, ENT_QUOTES, 'UTF-8');
    if (isset($cache[$url])) { return $cache[$url]; }

    $id = (int) url_to_postid($url);
    if (!$id) {
        $path = parse_url($url, PHP_URL_PATH);
        if (is_string($path) && $path !== '') {
            $slug = basename(untrailingslashit($path));
            if ($slug !== '') {
                $post = get_page_by_path($slug, OBJECT, 'product');
                if ($post && isset($post->ID)) { $id = (int) $post->ID; }
            }
        }
    }
    $cache[$url] = $id;
    return $id;
}

/** Estilos del bloque de comparador de tiendas y la etiqueta "Desde". */
function odm_ofertas_tiendas_css() {
    static $impreso = false;
    if ($impreso) { return ''; }
    $impreso = true;
    return '<style id="odm-ofertas-tiendas-css">
.omv-desde{font-size:.7em;font-weight:600;opacity:.75;margin-right:4px;letter-spacing:.01em}
.omv-offers{margin:20px 0 12px;border:1px solid var(--omv-line,#D8E0E8);border-radius:var(--omv-r,14px);background:#fff;overflow:hidden}
.omv-offers__head{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:12px 16px;background:var(--omv-tint,#F5F8FB);border-bottom:1px solid var(--omv-line,#D8E0E8)}
.omv-offers__title{margin:0;font-size:1.05rem;font-weight:700;color:var(--omv-ink,#0B1B2B)}
.omv-offers__count{font-size:.82rem;font-weight:600;padding:3px 10px;border-radius:999px;background:var(--omv-navy,#0B1B2B);color:#fff;white-space:nowrap}
.omv-offers__list{list-style:none;margin:0;padding:0}
.omv-offers__row{display:flex;align-items:center;justify-content:space-between;gap:14px;padding:13px 16px;border-bottom:1px solid var(--omv-line,#D8E0E8)}
.omv-offers__row:last-child{border-bottom:0}
.omv-offers__row--best{background:rgba(11,27,43,.025)}
.omv-offers__store{min-width:0;flex:1}
.omv-offers__store-top{display:flex;flex-wrap:wrap;align-items:center;gap:6px}
.omv-offers__name{font-weight:700;font-size:1rem;color:var(--omv-ink,#0B1B2B)}
.omv-offers__pill{display:inline-block;padding:2px 8px;border-radius:999px;font-size:.75rem;font-weight:700;line-height:1.3}
.omv-offers__pill--best{background:#dcfce7;color:#166534}
.omv-offers__pill--disc{background:#fee2e2;color:#991b1b}
.omv-offers__pill--cup{background:#fef3c7;color:#92400e;font-family:monospace}
.omv-offers__sub{margin-top:3px;font-size:.84rem;color:#5b6775}
.omv-offers__cta{display:flex;align-items:center;gap:12px;flex-shrink:0}
.omv-offers__prices{text-align:right;line-height:1.2}
.omv-offers__price{display:block;font-size:1.15rem;font-weight:800;color:var(--omv-ink,#0B1B2B);white-space:nowrap}
.omv-offers__old{display:block;font-size:.82rem;color:#73808f;text-decoration:line-through;white-space:nowrap}
.omv-offers__btn{margin:0!important;padding:9px 14px!important;font-size:.9rem!important;white-space:nowrap}
@media (max-width:600px){
  .omv-offers__row{flex-direction:column;align-items:stretch;gap:10px}
  .omv-offers__cta{justify-content:space-between}
  .omv-offers__prices{text-align:left}
}
</style>';
}

add_action('wp_head', function () {
    if (is_admin()) { return; }
    echo odm_ofertas_tiendas_css();
}, 20);

/** Genera el HTML de la tabla de ofertas para la ficha de producto. */
function odm_render_tabla_ofertas($product_id, $ofertas = null) {
    if ($ofertas === null) {
        $ofertas = odm_obtener_ofertas_ordenadas($product_id);
    }
    if (!$ofertas) { return ''; }

    $titulo = get_the_title($product_id);
    $ram = trim((string) get_post_meta($product_id, 'memoria', true));
    $rom = trim((string) get_post_meta($product_id, 'capacidad', true));
    $variante = trim($ram . ($ram !== '' && $rom !== '' ? ' / ' : '') . $rom);
    $n = count($ofertas);

    $html  = odm_ofertas_tiendas_css();
    $html .= '<section class="omv-offers" aria-label="Ofertas por tienda">';
    $html .= '<div class="omv-offers__head">';
    $html .= '<h2 class="omv-offers__title">Mejores precios y ofertas' . ($titulo !== '' ? ' del ' . esc_html($titulo) : '') . '</h2>';
    $html .= '<span class="omv-offers__count">' . $n . ' ' . ($n === 1 ? 'tienda' : 'tiendas') . '</span>';
    $html .= '</div>';
    $html .= '<ul class="omv-offers__list">';

    foreach ($ofertas as $i => $o) {
        $es_mejor = ($i === 0 && $n > 1);
        $desc_pct = ($o['precio_anterior'] > $o['precio'])
            ? (int) round((1 - ($o['precio'] / $o['precio_anterior'])) * 100)
            : 0;
        $detalles = array();
        if ($variante !== '') { $detalles[] = $variante; }
        if ($o['enviado_desde'] !== '') { $detalles[] = 'Envío desde ' . $o['enviado_desde']; }
        $tiene_cupon = ($o['cupon'] !== '' && strtoupper($o['cupon']) !== 'OFERTA PROMO');

        $html .= '<li class="omv-offers__row' . ($es_mejor ? ' omv-offers__row--best' : '') . '">';
        $html .= '<div class="omv-offers__store">';
        $html .= '<div class="omv-offers__store-top">';
        $html .= '<span class="omv-offers__name">' . esc_html($o['tienda']) . '</span>';
        if ($es_mejor) {
            $html .= '<span class="omv-offers__pill omv-offers__pill--best">Mejor precio</span>';
        }
        if ($desc_pct >= 5) {
            $html .= '<span class="omv-offers__pill omv-offers__pill--disc">-' . $desc_pct . '%</span>';
        }
        if ($tiene_cupon) {
            $html .= '<span class="omv-offers__pill omv-offers__pill--cup">Cupón: ' . esc_html($o['cupon']) . '</span>';
        }
        $html .= '</div>';
        if ($detalles) {
            $html .= '<div class="omv-offers__sub">' . esc_html(implode(' · ', $detalles)) . '</div>';
        }
        $html .= '</div>';

        $html .= '<div class="omv-offers__cta">';
        $html .= '<div class="omv-offers__prices">';
        $html .= '<span class="omv-offers__price">' . esc_html(odm_formatear_eur($o['precio'])) . '</span>';
        if ($o['precio_anterior'] > $o['precio']) {
            $html .= '<del class="omv-offers__old">' . esc_html(odm_formatear_eur($o['precio_anterior'])) . '</del>';
        }
        $html .= '</div>';
        $html .= '<a class="omv-btn omv-offers__btn" href="' . esc_url($o['url_venta']) . '" target="_blank" rel="sponsored nofollow noopener">Comprar en ' . esc_html($o['tienda']) . '</a>';
        $html .= '</div>';
        $html .= '</li>';
    }

    $html .= '</ul></section>';
    return $html;
}

add_shortcode('omv_ofertas_tiendas', function ($atts) {
    $a = shortcode_atts(array('id' => 0), $atts);
    $id = (int) $a['id'] ?: (int) get_queried_object_id();
    return $id ? odm_render_tabla_ofertas($id) : '';
});

/**
 * 1) Ficha de producto [omv_single] (prioridad 9, antes de ficha-caracteristicas.php).
 * Sustituye el botón único por la tabla de ofertas ordenadas por precio y antepone "Desde".
 */
add_filter('do_shortcode_tag', function ($output, $tag) {
    if ($tag !== 'omv_single' || is_admin() || !function_exists('wc_get_product')) { return $output; }
    $id = (int) get_queried_object_id();
    if (!$id || get_post_type($id) !== 'product') { return $output; }
    $ofertas = odm_obtener_ofertas_ordenadas($id);
    if (!$ofertas) { return $output; }

    $n = count($ofertas);
    if ($n > 1) {
        // Antepone "Desde" al precio principal de la ficha.
        $output = preg_replace('/<span class="omv-price">/', '<span class="omv-desde">Desde </span><span class="omv-price">', $output, 1);
        // En el bloque de datos, indica el número de tiendas disponibles.
        $output = preg_replace(
            '#<dt>Tienda</dt>\s*<dd>.*?</dd>#s',
            '<dt>Tiendas</dt><dd>' . $n . ' tiendas disponibles</dd>',
            $output,
            1
        );
    }

    $tabla = odm_render_tabla_ofertas($id, $ofertas);
    $reemplazado = 0;
    $nuevo = preg_replace_callback(
        '#<p>\s*<a\b[^>]*class="[^"]*\bomv-btn\b[^"]*"[^>]*>.*?</a>\s*</p>#s',
        function () use ($tabla) { return $tabla; },
        $output,
        1,
        $reemplazado
    );
    if ($reemplazado > 0 && is_string($nuevo)) {
        return $nuevo;
    }

    // Fallback si el tema no envuelve el botón en <p>.
    $nuevo = preg_replace_callback(
        '#<a\b[^>]*class="[^"]*\bomv-btn\b[^"]*"[^>]*>.*?</a>#s',
        function () use ($tabla) { return $tabla; },
        $output,
        1,
        $reemplazado
    );
    if ($reemplazado > 0 && is_string($nuevo)) {
        return $nuevo;
    }

    $pos = strpos($output, '<p class="omv-note">');
    return ($pos !== false) ? substr($output, 0, $pos) . $tabla . substr($output, $pos) : $output . $tabla;
}, 9, 2);

/**
 * 2) Tarjetas de listado (.omv-card): para productos con múltiples tiendas en ofertas_tiendas,
 * muestra "Desde X €", "En N tiendas" y cambia el botón a "Ver N ofertas" apuntando a la ficha.
 */
function odm_transformar_tarjetas_html($html) {
    if (!is_string($html) || is_admin() || strpos($html, 'omv-card') === false) {
        return $html;
    }
    return preg_replace_callback('#<article\b[^>]*class="[^"]*\bomv-card\b[^"]*"[^>]*>.*?</article>#s', function ($m) {
        $card = $m[0];
        $url = '';
        if (preg_match('#<h3[^>]*class="[^"]*\bomv-card__title\b[^"]*"[^>]*>\s*<a[^>]+href="([^"]+)"#s', $card, $um)) {
            $url = $um[1];
        } elseif (preg_match('#<a[^>]*class="[^"]*\bomv-card__media\b[^"]*"[^>]+href="([^"]+)"#s', $card, $um)) {
            $url = $um[1];
        }
        if ($url === '') { return $card; }

        $post_id = odm_resolver_product_id_por_url($url);
        if (!$post_id) { return $card; }

        $ofertas = odm_obtener_ofertas_ordenadas($post_id);
        $n = count($ofertas);
        if ($n <= 1) { return $card; }

        // "Desde X €" en el precio de la tarjeta.
        if (strpos($card, 'omv-desde') === false) {
            $card = preg_replace('/<span class="omv-price">/', '<span class="omv-desde">Desde </span><span class="omv-price">', $card, 1);
        }
        // "En N tiendas" en lugar de "Tienda: X".
        $card = preg_replace(
            '#<strong class="omv-store">.*?</strong>#s',
            '<strong class="omv-store">En ' . $n . ' tiendas</strong>',
            $card,
            1
        );
        // El botón lleva a la ficha para ver todas las ofertas.
        $btn_html = '<a class="omv-btn" href="' . esc_url(html_entity_decode($url, ENT_QUOTES, 'UTF-8')) . '">Ver ' . $n . ' ofertas</a>';
        $card = preg_replace_callback(
            '#<a\b[^>]*class="[^"]*\bomv-btn\b[^"]*"[^>]*>.*?</a>#s',
            function () use ($btn_html) { return $btn_html; },
            $card,
            1
        );

        return $card;
    }, $html);
}

add_filter('do_shortcode_tag', function ($output, $tag) {
    if ($tag === 'omv_single') { return $output; }
    return odm_transformar_tarjetas_html($output);
}, 15, 2);

add_filter('render_block', function ($block_content) {
    return odm_transformar_tarjetas_html($block_content);
}, 15, 1);
