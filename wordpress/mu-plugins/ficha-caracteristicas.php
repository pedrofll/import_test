<?php
/**
 * Plugin Name: Ficha de producto: características (Smart-GSM)
 * Description: Muestra en la ficha de producto las características técnicas guardadas en la descripción de su subcategoría.
 */
if (!defined('ABSPATH')) { exit; }

/** Subcategoría del producto con mejor ficha (la descripción más larga). */
function odm_ficha_descripcion($product_id) {
    $terms = get_the_terms($product_id, 'product_cat');
    if (!is_array($terms)) { return ''; }
    $mejor = '';
    foreach ($terms as $t) {
        if ((int) $t->parent === 0) { continue; }
        $d = trim((string) $t->description);
        if ($d !== '' && strlen($d) > strlen($mejor)) { $mejor = $d; }
    }
    return $mejor;
}

/** Convierte la descripción (<b>Sección</b> + <strong>Campo:</strong> valor) en [[sección, [[campo, valor], ...]], ...]. */
function odm_ficha_parsear($desc) {
    $secciones = array();
    $actual = null;
    foreach (preg_split('/\r?\n/', (string) $desc) as $linea) {
        $linea = trim($linea);
        if ($linea === '') { continue; }
        if (preg_match('#^<b>(.*?)</b>$#i', $linea, $m)) {
            if ($actual !== null && !empty($actual[1])) { $secciones[] = $actual; }
            $actual = array(trim(wp_strip_all_tags(html_entity_decode($m[1]))), array());
        } elseif (preg_match('#^<strong>(.*?)</strong>\s*(.*)$#i', $linea, $m)) {
            if ($actual === null) { $actual = array('Ficha técnica', array()); }
            $campo = rtrim(trim(wp_strip_all_tags(html_entity_decode($m[1]))), ':');
            $valor = trim(wp_strip_all_tags(html_entity_decode($m[2])));
            if ($campo !== '' && $valor !== '') { $actual[1][] = array($campo, $valor); }
        } else {
            // Texto suelto (formato antiguo: "Ficha técnica" como título)
            if ($actual !== null && !empty($actual[1])) { $secciones[] = $actual; }
            $actual = array(trim(wp_strip_all_tags(html_entity_decode($linea))), array());
        }
    }
    if ($actual !== null && !empty($actual[1])) { $secciones[] = $actual; }
    return $secciones;
}

function odm_ficha_html($product_id) {
    $secciones = odm_ficha_parsear(odm_ficha_descripcion($product_id));
    if (!$secciones) { return ''; }
    $o  = '<style>'
        . '.omv-specs{margin-top:32px}'
        . '.omv-specs__grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:16px}'
        . '.omv-specs__card{border:1px solid rgba(0,0,0,.1);border-radius:12px;padding:14px 16px;background:#fff}'
        . '.omv-specs__card h3{margin:0 0 8px;font-size:1rem}'
        . '.omv-specs__card dl{margin:0}'
        . '.omv-specs__card dt{font-size:.8rem;opacity:.65;margin-top:8px}'
        . '.omv-specs__card dd{margin:0;font-size:.95rem;overflow-wrap:anywhere}'
        . '</style>';
    $o .= '<section class="omv-section omv-specs"><div class="omv-section__head"><h2>Características</h2></div><div class="omv-specs__grid">';
    foreach ($secciones as $s) {
        $o .= '<div class="omv-specs__card"><h3>' . esc_html($s[0]) . '</h3><dl>';
        foreach ($s[1] as $f) {
            $o .= '<dt>' . esc_html($f[0]) . '</dt><dd>' . esc_html($f[1]) . '</dd>';
        }
        $o .= '</dl></div>';
    }
    return $o . '</div></section>';
}

/** Añade el bloque a la ficha que dibuja el shortcode [omv_single], antes de "Más ofertas". */
add_filter('do_shortcode_tag', function ($output, $tag) {
    if ($tag !== 'omv_single' || !function_exists('wc_get_product')) { return $output; }
    $id = (int) get_queried_object_id();
    if (!$id || get_post_type($id) !== 'product') { return $output; }
    $bloque = odm_ficha_html($id);
    if ($bloque === '') { return $output; }
    $pos = strpos($output, '<section class="omv-section">');
    if ($pos !== false) { return substr($output, 0, $pos) . $bloque . substr($output, $pos); }
    $pos = strrpos($output, '</div>');
    return $pos !== false ? substr($output, 0, $pos) . $bloque . substr($output, $pos) : $output . $bloque;
}, 10, 2);
